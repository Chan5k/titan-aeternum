//! V3 SQL across a fixed-sequence checkpoint. The control is the same V3
//! engine, with the same commands and no generation migration or checkpoint.
//! A third engine checkpoints synchronously to supply a physical page oracle.
//! Opt-in generations require Unix directory durability.
#![cfg(unix)]
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use tempfile::{tempdir, TempDir};
use titan::{
    storage::{CheckpointBudget, PreparedCheckpoint},
    tx::Engine,
};

const ADD: &str = "UPDATE a SET n=n+1 WHERE id=1";
type Reply = Result<Value, String>;

fn sql(text: &str) -> Value {
    json!({"type":"sql","sql":text,"params":[]})
}

fn stable(mut reply: Reply) -> Reply {
    // Only the immediate EXPLAIN timings are nondeterministic. Never edit
    // snapshot bytes, persisted receipts, or the requests sent to either side.
    if let Ok(result) = &mut reply {
        if let Some(plan) = result.get_mut("plan").and_then(Value::as_array_mut) {
            for step in plan {
                step.as_object_mut().unwrap().remove("elapsed_us");
            }
        }
    }
    reply
}

struct Run {
    subject: Engine,
    control: Engine,
    oracle: Engine,
    dir: TempDir,
    at: u64,
}

impl Run {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let mut run = Self {
            subject: Engine::open(dir.path().join("subject")).unwrap(),
            control: Engine::open(dir.path().join("control")).unwrap(),
            oracle: Engine::open(dir.path().join("oracle")).unwrap(),
            dir,
            at: 0,
        };
        run.apply(&sql(
            "CREATE TABLE a (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)",
        ))
        .unwrap();
        run.apply(&sql(
            "INSERT INTO a VALUES(1,'one',10),(2,'two',20),(3,'three',30)",
        ))
        .unwrap();
        // A physical-only batch deliberately offsets the Store sequence from
        // the logical apply index. A checkpoint must use the former.
        run.control.migrate_incremental().unwrap();
        run.subject.migrate_incremental().unwrap();
        run.oracle.migrate_incremental().unwrap();
        run.subject.enable_checkpoint_generations().unwrap();
        run.compare();
        run
    }

    fn compare(&self) {
        assert_eq!(self.control.applied_index(), self.at);
        assert_eq!(self.subject.applied_index(), self.at);
        let expected = self.control.export_snapshot().unwrap();
        let actual = self.subject.export_snapshot().unwrap();
        assert!(
            actual == expected,
            "index {}: subject {:x} != control {:x}",
            self.at,
            Sha256::digest(&actual),
            Sha256::digest(&expected)
        );
    }

    fn apply(&mut self, cmd: &Value) -> Reply {
        self.at += 1;
        let expected = stable(self.control.apply(self.at, cmd).unwrap());
        let actual = stable(self.subject.apply(self.at, cmd).unwrap());
        assert_eq!(stable(self.oracle.apply(self.at, cmd).unwrap()), expected);
        assert_eq!(
            serde_json::to_vec(&actual).unwrap(),
            serde_json::to_vec(&expected).unwrap(),
            "reply at {} for {cmd}",
            self.at
        );
        self.compare();
        actual
    }

    fn guard(&self, text: &str) -> Value {
        let deadline = self.at + 1;
        let mut op = sql(text);
        op["guarded_request"] = json!(true);
        op["request_id"] = json!(format!("r1.{deadline}.{deadline:032x}"));
        op
    }

    fn write(&mut self, cmd: &Value) -> Value {
        let reply = self.apply(cmd).unwrap();
        assert_eq!(reply["affected"], 1);
        assert_eq!(
            self.subject.stats()["last_local_apply"]["incremental"],
            true,
            "{cmd}"
        );
        reply
    }

    fn sequence(&self) -> u64 {
        self.subject.stats()["storage"]["sequence"]
            .as_u64()
            .unwrap()
    }

    fn synchronous_cut(&mut self) -> u64 {
        let cut = self.sequence();
        self.oracle.checkpoint().unwrap();
        assert_eq!(self.oracle.stats()["storage"]["checkpoint_sequence"], cut);
        assert!(self.oracle.export_snapshot().unwrap() == self.control.export_snapshot().unwrap());
        cut
    }

    fn publish(&mut self, cut: u64, prepared: PreparedCheckpoint) {
        let end = self.sequence();
        let result = self
            .subject
            .publish_checkpoint_generation(prepared)
            .unwrap();
        self.check_cut(cut);
        assert_eq!(self.sequence(), end);
        assert_eq!(result.checkpoint_sequence, cut);
        assert_eq!(result.durable_sequence, end);
        assert_eq!(result.retained_suffix_frames, end - cut);
        assert!(!result.cleanup_pending);
        // The synchronous engine has exactly the suffix in its unsegmented WAL.
        for db in [&self.oracle, &self.subject] {
            assert_eq!(
                db.stats()["storage"]["wal_bytes"],
                result.retained_suffix_bytes
            );
        }
        // Replay of the suffix can mask a post-cut write included in the base.
        // Compare the published page file itself, independent of the suffix.
        let expected = fs::read(self.dir.path().join("oracle/titan.pages")).unwrap();
        let file = format!("subject/checkpoint-{:016x}.pages", result.checkpoint_id);
        let actual = fs::read(self.dir.path().join(file)).unwrap();
        assert!(
            actual == expected,
            "page bytes differ from synchronous cut {cut}"
        );
        println!(
            "V3 fixed pages: cut={cut} bytes={} sha256={:x} suffix_frames={} suffix_bytes={}",
            actual.len(),
            Sha256::digest(actual),
            result.retained_suffix_frames,
            result.retained_suffix_bytes,
        );
    }

    fn check_cut(&self, cut: u64) {
        self.compare();
        let stats = self.subject.stats();
        assert_eq!(stats["incremental_sql"], true);
        assert_eq!(stats["incremental_overlay"]["anchor"], 2);
        assert_eq!(stats["storage"]["checkpoint_sequence"], cut);
        assert!(stats["storage"]["wal_bytes"].as_u64().unwrap() > 0);
        assert!(stats["inspector_error"].is_null());
        assert_eq!(self.control.stats()["storage"]["checkpoint_sequence"], 0);
    }

    fn reopen(mut self, cut: u64) -> Self {
        let end = self.sequence();
        let overlay = self.subject.stats()["incremental_overlay"].clone();
        let expected = self.control.export_snapshot().unwrap();
        assert_eq!(&expected[..8], b"TITNSM02");
        drop(self.subject);
        self.subject = Engine::open(self.dir.path().join("subject")).unwrap();
        self.check_cut(cut);
        let stats = self.subject.stats();
        assert_eq!(stats["incremental_overlay"], overlay);
        assert_eq!(self.sequence(), end);
        assert_eq!(stats["storage"]["recovered_batches"], end - cut);
        assert_eq!(stats["storage"]["torn_bytes"], 0);
        println!(
            "V3 cold reopen: cut={cut} end={end} applied={} suffix={} canonical_sha256={:x}",
            self.at,
            end - cut,
            Sha256::digest(expected)
        );
        self
    }

    fn rows(&self, query: &str, expected: Value, operator: Option<&str>) {
        let cmd = sql(query);
        let result = stable(self.subject.read_committed(&cmd));
        assert_eq!(result, stable(self.control.read_committed(&cmd)));
        let result = result.unwrap();
        assert_eq!(result["rows"], expected, "{query}");
        if let Some(name) = operator {
            assert!(
                result["plan"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|op| op["operator"] == name),
                "{query} did not use {name}"
            );
        }
    }
}

#[test]
fn v3_overlay_and_shared_receipt_fifo_survive_two_fixed_cuts_and_wal_suffixes() {
    let mut p = Run::new();
    let old = p.guard(ADD);
    p.write(&old);
    p.write(&p.guard("DELETE FROM a WHERE id=2"));
    let edge = p.guard("INSERT INTO a VALUES(4,'two',40)");
    let edge_result = p.write(&edge);
    let conflict = p.guard("INSERT INTO a VALUES(5,'three',50)");
    let violation = p.apply(&conflict).unwrap_err();
    assert!(violation.contains("unique violation"));

    let cut = p.synchronous_cut();
    assert_ne!(cut, p.at);
    let capture = p
        .subject
        .begin_checkpoint_generation(CheckpointBudget::default())
        .unwrap();
    p.compare();
    // Transfer 'one' to a new owner and leave a second anchor tombstone.
    // These are definitely *after* capture, not scheduled by a sleep.
    p.write(&p.guard("UPDATE a SET code='alpha' WHERE id=1"));
    p.write(&p.guard("DELETE FROM a WHERE id=3"));
    p.write(&p.guard("INSERT INTO a VALUES(6,'one',60)"));
    let worker = std::thread::spawn(move || capture.build());
    let mut legacy = sql(ADD);
    for i in 0..60 {
        legacy["request_id"] = json!(format!("legacy-{i}"));
        p.write(&legacy);
        p.write(&p.guard(ADD));
        p.write(&sql(ADD)); // advances logical time, does not consume FIFO space
    }
    legacy["request_id"] = json!("legacy-last");
    let legacy_result = p.write(&legacy);
    p.write(&p.guard(ADD));
    p.write(&sql(ADD));
    let prepared = worker.join().unwrap().unwrap();
    p.compare();
    p.publish(cut, prepared);
    let latest = p.guard(ADD);
    let latest_result = p.write(&latest);
    p = p.reopen(cut);
    let unchanged = json!([[1, "alpha", 195], [4, "two", 40], [6, "one", 60]]);
    p.rows("SELECT * FROM a ORDER BY id", unchanged.clone(), None);
    p.rows(
        "SELECT * FROM a WHERE id=2",
        json!([]),
        Some("Primary Key Index Scan"),
    );
    p.rows(
        "SELECT * FROM a WHERE code='one'",
        json!([[6, "one", 60]]),
        Some("Unique Index Scan"),
    );
    p.rows(
        "SELECT * FROM a WHERE code='three'",
        json!([]),
        Some("Unique Index Scan"),
    );

    // Exactly 127 admissions after 'edge': conflict + 3 handoff commands
    // + 61 legacy + 61 guarded + latest. Retained outcomes beat expiration.
    let version = p.subject.stats()["version"].clone();
    assert!(p.apply(&old).unwrap_err().starts_with("REQUEST_EXPIRED"));
    assert_eq!(p.subject.stats()["deduplicated"], 0);
    assert_eq!(p.apply(&edge).unwrap(), edge_result);
    assert_eq!(p.apply(&conflict).unwrap_err(), violation);
    assert_eq!(p.apply(&legacy).unwrap(), legacy_result);
    assert_eq!(p.apply(&latest).unwrap(), latest_result);
    assert_eq!(p.subject.stats()["deduplicated"], 4);
    let mut changed = latest.clone();
    changed["sql"] = json!("UPDATE a SET n=0 WHERE id=1");
    assert!(p.apply(&changed).unwrap_err().contains("reused"));
    // The existing counter counts receipt hits, including mismatched payloads.
    assert_eq!(p.subject.stats()["deduplicated"], 5);
    assert_eq!(p.subject.stats()["version"], version);
    p.rows("SELECT * FROM a ORDER BY id", unchanged, None);

    // Re-capture the recovered generation. One new admission evicts edge,
    // but not the cached rejection, despite retrying both in the prior cut.
    let cut2 = p.synchronous_cut();
    assert!(cut2 > cut);
    let capture = p
        .subject
        .begin_checkpoint_generation(CheckpointBudget::default())
        .unwrap();
    p.write(&p.guard(ADD));
    let prepared = std::thread::spawn(move || capture.build())
        .join()
        .unwrap()
        .unwrap();
    p.publish(cut2, prepared);
    p.write(&sql("DELETE FROM a WHERE id=4"));
    p = p.reopen(cut2);
    assert!(p.apply(&edge).unwrap_err().starts_with("REQUEST_EXPIRED"));
    assert_eq!(p.apply(&conflict).unwrap_err(), violation);
    assert_eq!(p.subject.stats()["deduplicated"], 6);
    // Both would now succeed as fresh commands. Neither retry executed SQL.
    p.write(&sql(edge["sql"].as_str().unwrap()));
    p.write(&sql(conflict["sql"].as_str().unwrap()));
    p.rows(
        "SELECT * FROM a ORDER BY id",
        json!([
            [1, "alpha", 196],
            [4, "two", 40],
            [5, "three", 50],
            [6, "one", 60]
        ]),
        None,
    );
}

#[test]
fn v3_aborted_job_keeps_receipts_and_writes_for_recovery_and_next_capture() {
    let mut p = Run::new();
    let base = p.subject.stats()["storage"]["checkpoint_sequence"]
        .as_u64()
        .unwrap();
    let first = p.guard(ADD);
    let first_result = p.write(&first);
    let capture = p
        .subject
        .begin_checkpoint_generation(CheckpointBudget::default())
        .unwrap();
    let deletion = p.guard("DELETE FROM a WHERE id=2");
    let delete_result = p.write(&deletion);
    let prepared = capture.build().unwrap();
    let before_abort = p.sequence();
    p.subject.abort_checkpoint_generation().unwrap();
    drop(prepared);
    p.compare();
    assert_eq!(p.sequence(), before_abort);
    p.write(&p.guard("INSERT INTO a VALUES(4,'two',40)"));
    p = p.reopen(base);
    assert_eq!(p.apply(&first).unwrap(), first_result);
    assert_eq!(p.apply(&deletion).unwrap(), delete_result);
    p.rows(
        "SELECT * FROM a WHERE code='two'",
        json!([[4, "two", 40]]),
        Some("Unique Index Scan"),
    );

    // The replacement must include the abandoned prefix and its suffix, but
    // not the following writes which restore both ID and UNIQUE to the anchor.
    let cut = p.synchronous_cut();
    let capture = p
        .subject
        .begin_checkpoint_generation(CheckpointBudget::default())
        .unwrap();
    p.write(&p.guard("DELETE FROM a WHERE id=4"));
    let prepared = capture.build().unwrap();
    p.write(&p.guard("INSERT INTO a VALUES(2,'two',20)"));
    p.publish(cut, prepared);
    p = p.reopen(cut);
    // Reapplying deletion instead of replaying the receipt would delete id=2 again.
    assert_eq!(p.apply(&deletion).unwrap(), delete_result);
    assert_eq!(p.subject.stats()["deduplicated"], 3);
    p.rows(
        "SELECT * FROM a ORDER BY id",
        json!([[1, "one", 11], [2, "two", 20], [3, "three", 30]]),
        None,
    );
    p.rows(
        "SELECT * FROM a WHERE code='two'",
        json!([[2, "two", 20]]),
        Some("Unique Index Scan"),
    );
}
