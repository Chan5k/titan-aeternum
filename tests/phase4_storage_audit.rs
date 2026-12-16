//! Independent client-side checker for the public single-store point API.
//! The checker intentionally retains the ENTIRE ordered append history: no
//! engine clocks as oracle inputs, shared B+ code, WAL decoder or MVCC logic.
//! All destructive fixtures are copies in test-owned TemporaryDirs.
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use titan::phase4_storage::{RecordStore, Transaction};

type Result<T = ()> = io::Result<T>;
type Value = Option<Vec<u8>>;

fn save_trace(name: &str, bytes: &[u8]) -> Result {
    println!(
        "trace {name}: {} bytes sha256={:x}",
        bytes.len(),
        Sha256::digest(bytes)
    );
    if let Some(dir) = std::env::var_os("TITAN_RECORD_HISTORY_DIR") {
        fs::create_dir_all(&dir)?;
        fs::write(
            Path::new(&dir).join(format!("phase4-storage-review-{name}.jsonl")),
            bytes,
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize)]
enum Op {
    Begin,
    Get(u8),
    Set(u8, Option<u8>),
    Commit,
    Abort,
    Checkpoint,
    Reopen,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
enum Seen {
    Done,
    Epoch(u64),
    Read(Value),
    Conflict,
}
#[derive(Clone, Debug, Serialize)]
struct Event {
    slot: usize,
    op: Op,
    observed: Seen,
}
use Op::*;

fn key(index: u8) -> Vec<u8> {
    match index {
        0 => vec![],
        1 => vec![0],
        2 => vec![0xff],
        3 => vec![0, 0xff],
        4 => vec![0xff, 0xff, 0],
        k => vec![0, k, 1, 0],
    }
}
fn value(index: Option<u8>) -> Value {
    index.map(|i| if i == 0 { vec![] } else { vec![0xff, i, 0] })
}

// Do not interpret non-conflict errors as normal contention.
fn status(result: Result<u64>) -> Result<Seen> {
    match result {
        Ok(epoch) => Ok(Seen::Epoch(epoch)),
        Err(e) if e.kind() == ErrorKind::WouldBlock => Ok(Seen::Conflict),
        Err(e) => Err(e),
    }
}

// One actual database per history. Commands are scheduled by the caller,
// not by the model: a faulty database cannot steer test generation.
fn execute(script: &[(usize, Op)]) -> Result<Vec<Event>> {
    let dir = tempdir()?;
    let mut store = RecordStore::open(dir.path())?;
    let mut tx = BTreeMap::<usize, Transaction>::new();
    let mut trace = Vec::new();
    for &(slot, op) in script {
        let observed = match op {
            Begin => {
                let t = store.begin()?;
                let epoch = t.snapshot();
                assert!(tx.insert(slot, t).is_none());
                Seen::Epoch(epoch)
            }
            Get(k) => Seen::Read(tx.get_mut(&slot).unwrap().get(&key(k))?),
            Set(k, v) => {
                let t = tx.get_mut(&slot).unwrap();
                if let Some(bytes) = value(v) {
                    t.put(&key(k), &bytes)?;
                } else {
                    t.delete(&key(k))?;
                }
                Seen::Done
            }
            Commit => status(tx.remove(&slot).unwrap().commit())?,
            Abort => {
                drop(tx.remove(&slot).unwrap());
                Seen::Done
            }
            Checkpoint => {
                store.checkpoint()?;
                Seen::Done
            }
            Reopen => {
                assert!(tx.is_empty());
                drop(store);
                store = RecordStore::open(dir.path())?;
                Seen::Done
            }
        };
        trace.push(Event { slot, op, observed });
    }
    assert!(tx.is_empty());
    Ok(trace)
}

#[derive(Default)]
struct ClientTx {
    start: usize,
    reads: BTreeSet<u8>,
    writes: BTreeMap<u8, Value>,
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum Policy {
    Normal,
    LatestRead,
    IgnoreReads,
    IgnoreBlindWrites,
    IgnoreDeletes,
    LoseReopen,
    Duplicate,
    LoseOwnWrites,
}

fn check(trace: &[Event], policy: Policy) -> std::result::Result<(), String> {
    let mut log: Vec<BTreeMap<u8, Value>> = Vec::new();
    let mut active = BTreeMap::<usize, ClientTx>::new();
    let at = |log: &[BTreeMap<u8, Value>], k| {
        log.iter()
            .rev()
            .find_map(|batch| batch.get(&k))
            .cloned()
            .flatten()
    };
    for (i, Event { slot, op, observed }) in trace.iter().enumerate() {
        let expected = match *op {
            Begin => {
                active.insert(
                    *slot,
                    ClientTx {
                        start: log.len(),
                        ..ClientTx::default()
                    },
                );
                // Epoch 1 creates the empty record namespace; logical user writes follow.
                Seen::Epoch(log.len() as u64 + 1)
            }
            Get(k) => {
                let t = active.get_mut(slot).unwrap();
                t.reads.insert(k);
                let end = if policy == Policy::LatestRead {
                    log.len()
                } else {
                    t.start
                };
                let staged = t.writes.get(&k).filter(|_| policy != Policy::LoseOwnWrites);
                Seen::Read(staged.cloned().unwrap_or_else(|| at(&log[..end], k)))
            }
            Set(k, v) => {
                active.get_mut(slot).unwrap().writes.insert(k, value(v));
                Seen::Done
            }
            Abort => {
                active.remove(slot).unwrap();
                Seen::Done
            }
            Commit => {
                let t = active.remove(slot).unwrap();
                let conflict = log[t.start..].iter().any(|b| {
                    b.iter().any(|(k, v)| {
                        (v.is_some() || policy != Policy::IgnoreDeletes)
                            && ((policy != Policy::IgnoreReads && t.reads.contains(k))
                                || (policy != Policy::IgnoreBlindWrites
                                    && t.writes.contains_key(k)))
                    })
                });
                if t.writes.is_empty() {
                    Seen::Epoch(t.start as u64 + 1)
                } else if conflict {
                    Seen::Conflict
                } else {
                    if policy == Policy::Duplicate {
                        log.push(t.writes.clone());
                    }
                    log.push(t.writes);
                    Seen::Epoch(log.len() as u64 + 1)
                }
            }
            Reopen => {
                if policy == Policy::LoseReopen {
                    log.pop();
                }
                Seen::Done
            }
            Checkpoint => Seen::Done,
        };
        if &expected != observed {
            return Err(format!("step {i} slot {slot} {op:?}: reference {expected:?} vs observed {observed:?}; prefix={:?}", &trace[i.saturating_sub(6)..i]));
        }
    }
    Ok(())
}

#[test]
fn negative_controls_and_aba() -> Result {
    let trace = execute(&[
        (0, Begin),
        (0, Get(0)),
        (1, Begin),
        (1, Set(0, Some(0))),
        (1, Get(0)),
        (1, Commit),
        (0, Get(0)),
        (2, Begin),
        (3, Begin),
        (3, Set(0, None)),
        (3, Commit),
        (2, Set(0, Some(5))),
        (2, Commit),
        (0, Set(1, Some(4))),
        (0, Commit),
        (0, Begin),
        (0, Get(0)),
        (0, Get(1)),
        (0, Set(2, Some(1))),
        (0, Commit),
        (1, Begin),
        (1, Get(2)),
        (1, Set(2, None)),
        (1, Abort),
        (0, Checkpoint),
        (0, Reopen),
        (0, Begin),
        (0, Get(2)),
        (0, Commit),
    ])?;
    check(&trace, Policy::Normal).unwrap();
    save_trace("witness", &serde_json::to_vec(&trace)?)?;
    use Policy::*;
    for mutation in [
        LatestRead,
        IgnoreReads,
        IgnoreBlindWrites,
        IgnoreDeletes,
        LoseReopen,
        Duplicate,
        LoseOwnWrites,
    ] {
        let diff = check(&trace, mutation).expect_err("wrong reference survived");
        println!(
            "wrong reference {mutation:?} detected at {}",
            diff.split(';').next().unwrap()
        );
    }
    // A corrupted success result on an actual conflict must also be rejected.
    let mut altered = trace;
    let event = altered
        .iter_mut()
        .find(|e| e.observed == Seen::Conflict)
        .unwrap();
    event.observed = Seen::Epoch(4);
    assert!(check(&altered, Normal).is_err());
    Ok(())
}

#[test]
fn all_two_client_api_schedules() -> Result {
    let mut n = 0;
    let mut conflicts = 0;
    for blind_overlap in [false, true] {
        // All linear extensions of two ordered B-R-W-C clients (8 choose 4).
        for mask in (0u16..256).filter(|n| n.count_ones() == 4) {
            let mut cursor = [0; 2];
            let mut script = vec![];
            for bit in 0..8 {
                let slot = (mask as usize >> bit) & 1;
                let read = slot as u8;
                let write = if blind_overlap { 2 } else { 1 - read };
                let op = [Begin, Get(read), Set(write, Some(read + 1)), Commit][cursor[slot]];
                script.push((slot, op));
                cursor[slot] += 1;
            }
            script.extend([
                (0, Reopen),
                (0, Begin),
                (0, Get(0)),
                (0, Get(1)),
                (0, Get(2)),
                (0, Commit),
            ]);
            let trace = execute(&script)?;
            check(&trace, Policy::Normal)
                .unwrap_or_else(|e| panic!("overlap={blind_overlap} mask={mask}: {e}"));
            conflicts += trace
                .iter()
                .filter(|e| e.observed == Seen::Conflict)
                .count();
            n += 1;
        }
    }
    assert_eq!(n, 140);
    println!("exhaustive API schedules={n} observed_conflicts={conflicts}");
    Ok(())
}

#[test]
fn randomized_multiversion_history() -> Result {
    use rand::{Rng, SeedableRng};
    let mut histories = Vec::new();
    let mut total = 0;
    let mut conflicts = 0;
    let mut writes = 0;
    for seed in [1, 17, 905, 0xbeef, 0x7755, 0x992299, 0x1234, 0x102010204040] {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let mut script = vec![];
        for _ in 0..4 {
            let mut open = [false; 8];
            for _ in 0..512 {
                let slot = rng.gen_range(0..open.len());
                let k = if rng.gen_ratio(1, 4) {
                    0
                } else {
                    rng.gen_range(0..16)
                };
                let op = if !open[slot] {
                    open[slot] = true;
                    Begin
                } else {
                    match rng.gen_range(0..100) {
                        0..=33 => Get(k),
                        34..=55 => Set(k, Some(rng.gen_range(0..12))),
                        56..=67 => Set(k, None),
                        68..=90 => {
                            open[slot] = false;
                            Commit
                        }
                        91..=98 => {
                            open[slot] = false;
                            Abort
                        }
                        _ => Checkpoint,
                    }
                };
                script.push((slot, op));
            }
            for (slot, active) in open.iter().enumerate() {
                if *active {
                    script.push((slot, Commit));
                }
            }
            script.extend([(0, Reopen), (0, Begin)]);
            for k in 0..16 {
                script.push((0, Get(k)));
            }
            script.push((0, Commit));
        }
        let trace = execute(&script)?;
        check(&trace, Policy::Normal).unwrap_or_else(|e| panic!("seed={seed}: {e}"));
        total += trace.len();
        conflicts += trace
            .iter()
            .filter(|e| e.observed == Seen::Conflict)
            .count();
        writes += trace.iter().filter(|e| matches!(e.op, Set(..))).count();
        serde_json::to_writer(&mut histories, &(seed, trace))?;
        histories.push(b'\n');
    }
    println!(
        "8 seeds operations={total} staged_put_delete={writes} observed_conflicts={conflicts}"
    );
    save_trace("model", &histories)
}

// Externally observed intervals, independently replayed without using the
// engine's epoch to choose a serial order.
#[derive(Clone, Debug, Serialize)]
struct Transfer {
    start_ns: u128,
    done_ns: u128,
    from: usize,
    to: usize,
    amount: i64,
    src: i64,
    dst: i64,
    result: Seen,
}
fn balance(t: &mut Transaction, index: usize) -> Result<i64> {
    let bytes = t.get(&[index as u8])?.expect("missing account");
    Ok(i64::from_le_bytes(
        bytes.try_into().expect("bad balance encoding"),
    ))
}
fn balances(t: &mut Transaction) -> Result<[i64; 4]> {
    Ok([
        balance(t, 0)?,
        balance(t, 1)?,
        balance(t, 2)?,
        balance(t, 3)?,
    ])
}
fn serial(initial: [i64; 4], remaining: &[&Transfer], expected: [i64; 4]) -> bool {
    if remaining.is_empty() {
        return initial == expected;
    }
    remaining.iter().enumerate().any(|(i, t)| {
        if initial[t.from] != t.src
            || initial[t.to] != t.dst
            || remaining.iter().any(|earlier| earlier.done_ns < t.start_ns)
        {
            return false;
        }
        let mut next = initial;
        next[t.from] -= t.amount;
        next[t.to] += t.amount;
        let mut rest = remaining.to_vec();
        rest.remove(i);
        serial(next, &rest, expected)
    })
}

#[test]
fn synchronized_ring_transfers() -> Result {
    let dir = tempdir()?;
    let store = RecordStore::open(dir.path())?;
    let mut init = store.begin()?;
    for k in 0..4 {
        init.put(&[k], &500i64.to_le_bytes())?;
    }
    init.commit()?;
    let mut expected = [500i64; 4];
    let origin = Instant::now();
    let mut output = Vec::new();
    let mut frozen = store.begin()?;
    for wave in 0..48 {
        let gate = Arc::new(Barrier::new(4));
        let threads: Vec<_> = (0..4)
            .map(|from| {
                let gate = gate.clone();
                let store = store.clone();
                thread::spawn(move || -> Result<Transfer> {
                    let start_ns = origin.elapsed().as_nanos();
                    let to = (from + 1) % 4;
                    let amount = (from + 1) as i64;
                    let prepared = (|| -> Result<_> {
                        let mut t = store.begin()?;
                        let src = balance(&mut t, from)?;
                        let dst = balance(&mut t, to)?;
                        t.put(&[from as u8], &(src - amount).to_le_bytes())?;
                        t.put(&[to as u8], &(dst + amount).to_le_bytes())?;
                        Ok((t, src, dst))
                    })();
                    gate.wait();
                    let (t, src, dst) = prepared?;
                    let result = status(t.commit())?;
                    Ok(Transfer {
                        start_ns,
                        done_ns: origin.elapsed().as_nanos(),
                        from,
                        to,
                        amount,
                        src,
                        dst,
                        result,
                    })
                })
            })
            .collect();
        let observed = threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Result<Vec<_>>>()?;
        let winners: Vec<_> = observed
            .iter()
            .filter(|t| matches!(t.result, Seen::Epoch(_)))
            .collect();
        let after = balances(&mut store.begin()?)?;
        serde_json::to_writer(&mut output, &(wave, expected, &observed, after))?;
        output.push(b'\n');
        assert_eq!(winners.len(), 2, "{observed:?}");
        for t in &observed {
            assert_eq!((t.src, t.dst), (expected[t.from], expected[t.to]));
        }
        assert!(
            serial(expected, &winners, after),
            "wave {wave}: {observed:?}"
        );
        let mut lost = after;
        lost[0] += 1;
        lost[1] -= 1;
        // The global balance still matches; a conservation-only check misses this.
        assert!(!serial(expected, &winners, lost));
        let all: Vec<_> = observed.iter().collect();
        assert!(!serial(expected, &all, after));
        assert_eq!(after.iter().sum::<i64>(), 2000);
        if wave % 8 == 3 {
            store.checkpoint()?;
        }
        assert_eq!(balances(&mut frozen)?, [500; 4]);
        expected = after;
    }
    frozen.commit()?;
    assert_eq!(store.retained_versions()?, 0);
    drop(store);
    assert_eq!(
        balances(&mut RecordStore::open(dir.path())?.begin()?)?,
        expected
    );
    println!("ring 48 waves x 4 clients: 96 commits, 96 conflicts; 96 bad histories rejected");
    save_trace("ring", &output)
}

fn seed_image(dir: &Path) -> Result<RecordStore> {
    let store = RecordStore::open(dir)?;
    let mut tx = store.begin()?;
    tx.put(b"a", b"old")?;
    tx.put(b"b", b"gone")?;
    tx.commit()?;
    store.checkpoint()?;
    Ok(store)
}
fn update(store: &RecordStore) -> Result<u64> {
    let mut tx = store.begin()?;
    tx.put(b"a", b"updated")?;
    tx.delete(b"b")?;
    tx.put(b"c", b"")?;
    tx.commit()
}
fn verify_image(dir: &Path, new: bool) -> Result {
    let mut t = RecordStore::open(dir)?.begin()?;
    if new {
        assert_eq!(t.get(b"a")?, Some(b"updated".to_vec()));
        assert_eq!(t.get(b"b")?, None);
        assert_eq!(t.get(b"c")?, Some(vec![]));
    } else {
        assert_eq!(t.get(b"a")?, Some(b"old".to_vec()));
        assert_eq!(t.get(b"b")?, Some(b"gone".to_vec()));
        assert_eq!(t.get(b"c")?, None);
    }
    assert_eq!(t.get(b"staged")?, None);
    Ok(())
}

#[test]
fn kill_after_acknowledgment() -> Result {
    // No Drop or graceful shutdown in the killed writer. The parent test
    // observes the acknowledgment file outside the database directory.
    const WORKER: &str = "TITAN_PHASE4_RECORD_TEST_CHILD";
    if let Some(dir) = std::env::var_os(WORKER) {
        let parent = Path::new(&dir);
        let path = parent.join("new-child");
        fs::create_dir(&path)?;
        let store = seed_image(&path)?;
        let mut in_flight = store.begin()?;
        in_flight.put(b"staged", b"never committed")?;
        let ack = update(&store)?;
        fs::write(parent.join("ack.tmp"), ack.to_string())?;
        fs::rename(parent.join("ack.tmp"), parent.join("ack"))?;
        thread::sleep(Duration::from_secs(60));
        panic!("child not killed");
    }
    let dir = tempdir()?;
    let path = dir.path().join("new-child");
    let ack = dir.path().join("ack");
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", "kill_after_acknowledgment"])
        .env(WORKER, dir.path())
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let start = Instant::now();
    while !ack.is_file() && start.elapsed() < Duration::from_secs(30) {
        if let Some(exit) = child.try_wait()? {
            panic!("child quit before ACK: {exit}");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let locked = ack.is_file() && RecordStore::open(&path).is_err();
    child.kill()?;
    let exit = child.wait()?;
    assert!(!exit.success() && locked);
    assert_eq!(fs::read_to_string(ack)?, "3");
    let recovery = Instant::now();
    verify_image(&path, true)?;
    println!("writer killed after ACK seq=3; pending invisible; reopen + four reads {:?} (single observation)",recovery.elapsed());
    Ok(())
}

#[test]
fn every_wal_prefix_and_corruption() -> Result {
    let source = tempdir()?;
    let root = source.path();
    let store = seed_image(root)?;
    let before = fs::read(root.join("titan.meta"))?;
    update(&store)?;
    drop(store);
    let after = fs::read(root.join("titan.meta"))?;
    let wal = fs::read(root.join("titan.wal"))?;
    let pages = fs::read(root.join("titan.pages"))?;
    let fixture = |meta: &[u8], log: &[u8], pages: &[u8]| -> Result<tempfile::TempDir> {
        let dir = tempdir()?;
        fs::write(dir.path().join("titan.meta"), meta)?;
        fs::write(dir.path().join("titan.wal"), log)?;
        fs::write(dir.path().join("titan.pages"), pages)?;
        Ok(dir)
    };
    let rejected = |dir: &Path| {
        let e = RecordStore::open(dir).err().expect("opened damaged store");
        assert_eq!(e.kind(), ErrorKind::InvalidData);
    };
    assert!(!wal.is_empty());
    for end in 0..wal.len() {
        let acknowledged = fixture(&after, &wal[..end], &pages)?;
        rejected(acknowledged.path());
        let interrupted = fixture(&before, &wal[..end], &pages)?;
        verify_image(interrupted.path(), false)?;
        update(&RecordStore::open(interrupted.path())?)?;
        verify_image(interrupted.path(), true)?;
        let mut bad = wal.clone();
        bad[end] ^= 0x40;
        let corrupt = fixture(&after, &bad, &pages)?;
        rejected(corrupt.path());
    }
    // Complete frame with older fence: commit outcome may be unknown to
    // the client, but recovery must expose all its edits or none, not half.
    let uncertain = fixture(&before, &wal, &pages)?;
    verify_image(uncertain.path(), true)?;
    let bad_meta = fixture(&vec![0; after.len()], &wal, &pages)?;
    rejected(bad_meta.path());
    let mut bad_pages = pages.clone();
    for at in [0, 4096, pages.len() - 1] {
        bad_pages[at] ^= 1;
        let corrupt = fixture(&after, &wal, &bad_pages)?;
        rejected(corrupt.path());
        bad_pages[at] ^= 1;
    }
    let pending = fixture(&after, &wal, &pages)?;
    fs::write(pending.path().join("titan.pages.next"), &pages[..128])?;
    verify_image(pending.path(), true)?;
    assert!(!pending.path().join("titan.pages.next").exists());
    // A coherent older image has no evidence of a newer acknowledgment.
    // Probe and report this limit, not a requirement that future builds accept it.
    let stale = fixture(&before, &[], &pages)?;
    let local_open = RecordStore::open(stale.path());
    match local_open {
        Ok(db) => {
            let actual = db.begin()?.snapshot();
            assert!(actual < 3);
            println!("LIMIT: coherent stale image accepted at {actual}; external ACK watermark=3 detects rollback");
        }
        Err(e) => println!("stale image rejected: {e}"),
    }
    println!("frame={} bytes: all shorter prefixes rejected for acknowledged frame and safely retried for unacknowledged frame; one bit flipped separately in every frame byte",wal.len());
    Ok(())
}

#[test]
fn failed_checkpoint_fences_until_recovery() -> Result {
    let dir = tempdir()?;
    let store = seed_image(dir.path())?;
    let mut pending = store.begin()?;
    pending.put(b"staged", b"pending")?;
    update(&store)?;
    let staged = dir.path().join("titan.pages.next");
    fs::create_dir(&staged)?;
    fs::write(staged.join("test"), b"occupied")?;
    assert!(store.checkpoint().is_err());
    assert!(store.begin().is_err());
    assert!(pending.get(b"staged").is_err());
    assert!(pending.commit().is_err());
    drop(store);
    fs::remove_file(staged.join("test"))?;
    fs::remove_dir(staged)?;
    verify_image(dir.path(), true)
}

#[test]
fn legal_limits_and_rejected_operations_are_atomic() -> Result {
    let dir = tempdir()?;
    let store = RecordStore::open(dir.path())?;
    let max_key = [0xff; 4049];
    let max_value = vec![42; 1 << 20];
    let mut txn = store.begin()?;
    txn.put(&max_key, &max_value)?;
    for k in 0..15 {
        txn.put(&[k], &max_value)?;
    }
    assert_eq!(
        txn.put(&[15], b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        txn.delete(&[0; 4050]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        txn.put(&max_key, &vec![0; (1 << 20) + 1])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(txn.get(&max_key)?, Some(max_value.clone()));
    txn.delete(&[0])?;
    txn.put(&[15], &max_value)?;
    txn.commit()?;
    store.checkpoint()?;
    drop(store);
    let mut t = RecordStore::open(dir.path())?.begin()?;
    assert_eq!(t.get(&max_key)?, Some(max_value));
    assert!(t.get(&[0])?.is_none());
    for k in 0u32..8190 {
        t.get(&k.to_le_bytes())?;
    }
    assert_eq!(
        t.put(b"one too many", b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    t.put(&max_key, b"legal replacement")?;
    t.commit()?;
    Ok(())
}

#[test]
fn pinned_history_budget_and_retirement() -> Result {
    let dir = tempdir()?;
    let store = RecordStore::open(dir.path())?;
    let mut frozen = store.begin()?;
    for group in 0u32..8 {
        let mut batch = store.begin()?;
        for i in 0..8192 {
            batch.put(&(group * 8192 + i).to_le_bytes(), b"x")?;
        }
        batch.commit()?;
    }
    assert_eq!(store.retained_versions()?, 65536);
    // Capacity failure is not a partial publish, even if an earlier key in
    // this same batch needed no new predecessor.
    let mut too_many = store.begin()?;
    too_many.put(&0u32.to_le_bytes(), b"y")?;
    too_many.put(&65536u32.to_le_bytes(), b"z")?;
    assert_eq!(too_many.commit().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(frozen.get(&0u32.to_le_bytes())?, None);
    let mut now = store.begin()?;
    assert_eq!(now.get(&0u32.to_le_bytes())?, Some(vec![b'x']));
    assert_eq!(now.get(&65536u32.to_le_bytes())?, None);
    assert_eq!(now.commit()?, 9);
    // One long reader pins an old predecessor, not all intermediate writes.
    for i in 0..8 {
        let mut hot = store.begin()?;
        hot.put(&0u32.to_le_bytes(), &[i])?;
        hot.commit()?;
        assert_eq!(frozen.get(&0u32.to_le_bytes())?, None);
    }
    assert_eq!(store.retained_versions()?, 65536);
    drop(frozen);
    assert_eq!(store.retained_versions()?, 0);
    let mut retry = store.begin()?;
    retry.put(&65536u32.to_le_bytes(), b"z")?;
    retry.commit()?;
    drop(store);
    let mut recovered = RecordStore::open(dir.path())?.begin()?;
    assert_eq!(recovered.get(&0u32.to_le_bytes())?, Some(vec![7]));
    assert_eq!(recovered.get(&65536u32.to_le_bytes())?, Some(vec![b'z']));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn write_limits_produce_real_io_errors() -> Result {
    // Limit only the dedicated writer child, never the parent, filesystem
    // or other clients. The shell's XFSZ disposition is inherited on exec.
    const WORKER: &str = "TITAN_PHASE4_RECORD_LIMIT_CHILD";
    if let Some(dir) = std::env::var_os(WORKER) {
        let dir = Path::new(&dir);
        let store = RecordStore::open(dir)?;
        let mut t = store.begin()?;
        if dir.ends_with("wal") {
            t.put(b"a", &[3; 8192])?;
            t.put(b"c", b"")?;
            t.delete(b"b")?;
        } else {
            t.put(b"a", b"updated")?;
            t.put(b"c", b"")?;
            t.delete(b"b")?;
        }
        let err = t
            .commit()
            .expect_err("writer unexpectedly acknowledged under file cap");
        assert_eq!(err.kind(), ErrorKind::FileTooLarge);
        assert!(store.begin().is_err());
        return Ok(());
    }
    let dir = tempdir()?;
    for mode in ["wal", "fence"] {
        let path = dir.path().join(mode);
        drop(seed_image(&path)?);
        let child=Command::new("/bin/sh")
            .args(["-c",r#"trap '' XFSZ && ulimit -f 1 && exec "$1" --exact write_limits_produce_real_io_errors"#,"titan-file-cap"])
            .arg(std::env::current_exe()?)
            .env(WORKER,&path)
            .output()?;
        assert!(
            child.status.success(),
            "{mode}: {} {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        let size = fs::metadata(path.join("titan.wal"))?.len();
        if mode == "wal" {
            assert!(size > 0 && size < 8192);
        } else {
            assert!(size > 0 && size < 512);
        }
        verify_image(&path, mode == "fence")?;
        println!(
            "{mode} file limit: no ACK, WAL bytes={size}, recovered new state={}",
            mode == "fence"
        );
    }
    Ok(())
}
