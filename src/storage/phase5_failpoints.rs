//! Event-driven process interruption in the unit-test binary only.
//! The parent advances a private worker one real boundary at a time.
//! No target name or pass/fail decision is ever sent to the worker.
use crate::phase4_storage::RecordStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::fs::{self, File};
use std::io::{self, BufRead, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    static ARMED: Cell<bool> = const { Cell::new(false) };
}

const CHILD_MODE: &str = "TITAN_PHASE5_TEST_CHILD";
const HARNESS: &str = "storage::phase5_failpoints::kill_matrix";
const TX: &str = "transfer:17";
const BEFORE_APPEND: &[&str] = &[
    "commit.invoke",
    "wal.before_append",
    "wal.header",
    "wal.payload",
];
const WRITE: &[&str] = &[
    "wal.appended",
    "wal.synced",
    "fence.before_write",
    "fence.written",
    "fence.synced",
    "index.before_publish",
    "index.mutated",
    "index.published",
    "commit.returned",
    "commit.ack",
];
const CHECKPOINT: &[&str] = &[
    "checkpoint.invoke",
    "checkpoint.staging_created",
    "checkpoint.before_finish",
    "checkpoint.file_synced",
    "checkpoint.before_publish",
    "checkpoint.published",
    "checkpoint.directory_barrier",
    "checkpoint.before_truncate",
    "checkpoint.truncated",
    "checkpoint.wal_synced",
    "checkpoint.ack",
];

pub(super) fn at(site: &'static str) {
    if ARMED.get() {
        step(site, None);
    }
}

fn wait_for_parent() {
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line, "next\n", "parent disconnected");
}

fn step(site: &str, seq: Option<u64>) {
    let msg = json!({"event": site, "seq": seq});
    {
        let mut out = io::stdout().lock();
        writeln!(out, "\n@step {msg}").unwrap();
        out.flush().unwrap();
    }
    wait_for_parent();
}

// Application-level deduplication, not a feature attributed to RecordStore.
// Invalid reuse of the ID or a stale precondition cannot execute a new debit.
fn transfer(db: &RecordStore, expected: u64, amount: u8) -> io::Result<(&'static str, u64)> {
    let mut tx = db.begin()?;
    let token = format!("{expected}:{amount}");
    let status = if let Some(recorded) = tx.get(TX.as_bytes())? {
        if recorded == token.as_bytes() {
            "duplicate"
        } else {
            "conflict"
        }
    } else if tx.snapshot() != expected {
        "stale"
    } else {
        let a = tx.get(b"a")?.unwrap()[0];
        let b = tx.get(b"b")?.unwrap()[0];
        tx.put(b"a", &[a.checked_sub(amount).unwrap()])?;
        tx.put(b"b", &[b.checked_add(amount).unwrap()])?;
        tx.delete(b"gone")?;
        tx.put(b"payload", &[0xA7; 8200])?;
        tx.put(b"empty", b"")?;
        tx.put(TX.as_bytes(), token.as_bytes())?;
        "applied"
    };
    Ok((status, tx.commit()?))
}

fn worker(mode: &str) -> io::Result<()> {
    wait_for_parent();
    if mode == "recovery" {
        ARMED.set(true);
        at("open.invoke");
        let db = RecordStore::open("db")?;
        step("open.returned", Some(db.stats()?.sequence));
    } else {
        assert_eq!(mode, "writer");
        let db = RecordStore::open("db")?;
        ARMED.set(true);
        at("commit.invoke");
        let (status, seq) = transfer(&db, 3, 37)?;
        assert_eq!(status, "applied");
        // Local API success does not imply the external caller got a reply.
        step("commit.returned", Some(seq));
        step("commit.ack", Some(seq));
        at("checkpoint.invoke");
        db.checkpoint()?;
        step("checkpoint.ack", Some(db.stats()?.sequence));
    }
    panic!("worker passed its final boundary without being killed")
}

struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn journal(log: &mut File, event: Value) -> io::Result<()> {
    writeln!(log, "{event}")?;
    log.sync_all()
}

fn interrupt(dir: &Path, log: &mut File, mode: &str, target: &str) -> io::Result<()> {
    interrupt_named(dir, log, mode, target, HARNESS)
}

fn interrupt_named(
    dir: &Path,
    log: &mut File,
    mode: &str,
    target: &str,
    harness: &str,
) -> io::Result<()> {
    let mut guard = Guard(
        Command::new(std::env::current_exe()?)
            .args(["--exact", harness, "--nocapture", "--test-threads=1"])
            .env(CHILD_MODE, mode)
            .current_dir(dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let child = &mut guard.0;
    let out = child.stdout.take().unwrap();
    let (send, receive) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in io::BufReader::new(out).lines().map_while(Result::ok) {
            if let Some(body) = line.strip_prefix("@step ") {
                if send.send(body.to_owned()).is_err() {
                    break;
                }
            }
        }
    });
    let mut pipe = child.stdin.take().unwrap();
    journal(
        log,
        json!({"event":"spawn", "role":mode, "pid":child.id(), "target":target}),
    )?;
    for _ in 0..96 {
        pipe.write_all(b"next\n")?;
        let line = receive
            .recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|e| panic!("unreached {mode}:{target}: {e}"));
        let event: Value = serde_json::from_str(&line)?;
        let stop = event["event"] == target;
        // Outside the store and worker: the ACK (if any) survives SIGKILL.
        journal(log, event)?;
        if stop {
            child.kill()?;
            let status = child.wait()?;
            reader.join().unwrap();
            assert!(!status.success());
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(status.signal(), Some(9));
            }
            return journal(
                log,
                json!({"event":"killed", "pid":child.id(), "status":status.to_string()}),
            );
        }
    }
    panic!("too many transitions while waiting for {mode}:{target}")
}

fn observe(db: &RecordStore) -> io::Result<Value> {
    let mut read = db.begin()?;
    let stats = db.stats()?;
    let payload = read
        .get(b"payload")?
        .map(|v| format!("{:x}", Sha256::digest(v)));
    let state = json!({
        "a":read.get(b"a")?, "b":read.get(b"b")?, "removed_key":read.get(b"gone")?,
        "empty":read.get(b"empty")?, "payload_sha256":payload, "receipt":read.get(TX.as_bytes())?,
        "sentinel":read.get(b"sentinel")?, "keys":stats.keys, "seq":stats.sequence,
    });
    assert_eq!(read.commit()?, stats.sequence);
    Ok(state)
}

fn expected(applied: bool) -> Value {
    if applied {
        json!({"a":[63], "b":[87], "removed_key":null, "empty":[], "seq":4, "keys":7,
            "payload_sha256":format!("{:x}",Sha256::digest([0xA7;8200])),
            "receipt":b"3:37", "sentinel":[19]})
    } else {
        json!({"a":[100], "b":[50], "removed_key":[17], "empty":null, "seq":3, "keys":5,
            "payload_sha256":null, "receipt":null, "sentinel":[19]})
    }
}

fn seed(dir: &Path) -> io::Result<u64> {
    let db = RecordStore::open(dir)?;
    let mut tx = db.begin()?;
    tx.put(b"a", &[100])?;
    tx.put(b"b", &[50])?;
    tx.put(b"gone", &[17])?;
    assert_eq!(tx.commit()?, 2);
    db.checkpoint()?;
    // The prior acknowledged WAL-only record must survive every case.
    let mut prior = db.begin()?;
    prior.put(b"sentinel", &[19])?;
    assert_eq!(prior.commit()?, 3);
    assert_eq!(observe(&db)?, expected(false));
    Ok(db.stats()?.wal_bytes)
}

fn history(path: &Path) -> io::Result<Vec<Value>> {
    fs::read_to_string(path)?
        .lines()
        .map(|s| serde_json::from_str(s).map_err(io::Error::from))
        .collect()
}

fn case(write: &str, recovery: Option<&str>, control: &str) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let witness = dir.path().join("external.jsonl");
    let mut log = File::create_new(&witness)?;
    let len = seed(&path)?;
    journal(
        &mut log,
        json!({"event":"seed.ack", "state":expected(false), "wal_bytes":len}),
    )?;
    if control == "coherent_rollback" {
        for name in [super::FENCE, super::WAL, super::SNAPSHOT] {
            fs::copy(path.join(name), dir.path().join(name))?;
        }
    }
    interrupt(dir.path(), &mut log, "writer", write)?;
    if let Some(point) = recovery {
        interrupt(dir.path(), &mut log, "recovery", point)?;
    }
    let events = history(&witness)?;
    let seen = |s: &str| events.iter().any(|e| e["event"] == s);
    let ack = seen("commit.ack");
    assert_eq!(ack, write == "commit.ack" || CHECKPOINT.contains(&write));
    let outcome = if ack { "acknowledged" } else { "unknown" };
    match control {
        "lost_frame" => {
            let wal = File::options().write(true).open(path.join(super::WAL))?;
            assert!(wal.metadata()?.len() > len);
            wal.set_len(len)?;
            wal.sync_all()?;
            drop(wal);
            journal(&mut log, json!({"event":"remove_acknowledged_frame"}))?;
        }
        "coherent_rollback" => {
            // Complete old image: no in-directory counter can expose rollback.
            for name in [super::FENCE, super::WAL, super::SNAPSHOT] {
                fs::copy(dir.path().join(name), path.join(name))?;
            }
            journal(&mut log, json!({"event":"restore_old_store"}))?;
        }
        "none" => {}
        _ => unreachable!(),
    }
    let mut observations = Vec::new();
    for _ in 0..2 {
        journal(&mut log, json!({"event":"restart"}))?;
        if control == "lost_frame" {
            let err = RecordStore::open(&path)
                .err()
                .expect("missing acknowledged WAL accepted");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(err.to_string().contains("missing committed data"));
            journal(
                &mut log,
                json!({"event":"rejected","reason":err.to_string()}),
            )?;
            continue;
        }
        let db = RecordStore::open(&path)?;
        let state = observe(&db)?;
        journal(
            &mut log,
            json!({"event":"read","state":state,"stats":db.stats()?}),
        )?;
        let applied = state == expected(true);
        assert!(applied || state == expected(false), "mixed state: {state}");
        if control == "coherent_rollback" {
            assert!(
                ack && !applied,
                "external witness must catch restored image"
            );
        } else {
            if seen("wal.synced") || ack {
                assert!(applied, "lost synced transaction");
            }
            if BEFORE_APPEND.contains(&write) {
                assert!(!applied, "incomplete frame replayed");
            }
        }
        assert!(!path.join(super::TEMP).try_exists()?);
        observations.push(applied);
    }
    if control == "none" {
        assert_eq!(
            observations[0], observations[1],
            "recovery changed the outcome"
        );
        let db = RecordStore::open(&path)?;
        let first = if observations[0] {
            "duplicate"
        } else {
            "applied"
        };
        // Absent prior receipt permits a stale-sequence test; a persisted
        // receipt rejects any different payload for the same transaction ID.
        for (pre, amount, wanted) in [
            (2, 37, if observations[0] { "conflict" } else { "stale" }),
            (3, 37, first),
            (3, 37, "duplicate"),
            (3, 22, "conflict"),
        ] {
            journal(
                &mut log,
                json!({"event":"retry.invoke", "expected":pre, "amount":amount}),
            )?;
            let (status, seq) = transfer(&db, pre, amount)?;
            let state = observe(&db)?;
            journal(
                &mut log,
                json!({"event":"retry.ack","status":status,"seq":seq,"state":state}),
            )?;
            assert_eq!(status, wanted);
            assert_eq!(state, expected(wanted != "stale"));
        }
        drop(db);
        let reopened = RecordStore::open(&path)?;
        let state = observe(&reopened)?;
        assert_eq!(state, expected(true));
        journal(
            &mut log,
            json!({"event":"final_restart.read","state":state}),
        )?;
    }
    let trace = json!({"tx":TX,"args":{"expected":3,"amount":37},"control":control,
        "write":write,"recovery":recovery,"client_outcome":outcome,"events":history(&witness)?});
    println!("\nP5:{trace}");
    Ok(())
}

#[test]
fn kill_matrix() -> io::Result<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        return worker(&mode);
    }
    for &site in BEFORE_APPEND.iter().chain(WRITE).chain(CHECKPOINT) {
        case(site, None, "none")?;
    }
    for (first, restarts) in [
        (
            "wal.payload",
            &[
                "recover.before_trim",
                "recover.trimmed",
                "recover.log_ready",
            ][..],
        ),
        (
            "wal.synced",
            &[
                "recover.scanned",
                "recover.log_synced",
                "fence.before_write",
                "fence.written",
                "fence.synced",
                "recover.refenced",
            ][..],
        ),
        (
            "commit.ack",
            &[
                "open.invoke",
                "open.locked",
                "open.snapshot_loaded",
                "recover.decoded",
                "open.recovered",
                "open.returned",
            ][..],
        ),
        ("checkpoint.file_synced", &["open.staging_removed"][..]),
        (
            "checkpoint.published",
            &[
                "recover.before_trim",
                "recover.trimmed",
                "recover.log_ready",
            ][..],
        ),
    ] {
        for &site in restarts {
            case(first, Some(site), "none")?;
        }
    }
    case("commit.ack", None, "lost_frame")?;
    case("commit.ack", None, "coherent_rollback")
}

#[cfg(target_os = "linux")]
mod incremental_sql;

#[cfg(target_os = "linux")]
pub(super) mod checkpoint_generation;

#[cfg(target_os = "linux")]
mod metadata;

#[cfg(target_os = "linux")]
mod group;
