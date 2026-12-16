//! V3 remains a control. Neither snapshots nor persisted receipts are normalized
//! here: compare entire bytes after every apply and every relevant reopen.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::{tempdir, TempDir};
use titan::{storage::Store, tx::Engine};

const ADD: &str = "UPDATE ledger SET n=n+1 WHERE id=1";

fn sql(text: &str) -> Value {
    json!({"type":"sql","sql":text,"params":[]})
}
fn guarded(text: &str, deadline: u64, nonce: u64) -> Value {
    json!({"type":"sql","sql":text,"params":[], "request_id":format!("r1.{deadline}.{nonce:032x}"),"guarded_request":true})
}
fn tx(text: &str) -> Value {
    json!({"type":"sql","sql":text,"params":[],"tx":"pinned/é"})
}
fn stable(mut result: Result<Value, String>) -> Result<Value, String> {
    // Only the immediate response contains node-local elapsed time.
    if let Ok(v) = &mut result {
        if let Some(plan) = v.get_mut("plan").and_then(Value::as_array_mut) {
            for step in plan {
                step.as_object_mut().unwrap().remove("elapsed_us");
            }
        }
    }
    result
}

struct Pair {
    old: Engine,
    new: Engine,
    root: TempDir,
}
impl Pair {
    fn seed() -> Self {
        let root = tempdir().unwrap();
        let mut p = Self {
            old: Engine::open(root.path().join("old")).unwrap(),
            new: Engine::open(root.path().join("new")).unwrap(),
            root,
        };
        p.step(sql(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, label TEXT UNIQUE, n INTEGER)",
        ))
        .unwrap();
        p.step(sql("INSERT INTO ledger VALUES (1,'one',0),(2,'two',0)"))
            .unwrap();
        p
    }
    fn migrate(&mut self) {
        let before = self.new.stats()["storage"]["sequence"].as_u64().unwrap();
        self.new.migrate_metadata().unwrap();
        self.new.migrate_metadata().unwrap();
        self.new.migrate_incremental().unwrap();
        assert_eq!(self.new.stats()["storage"]["sequence"], before + 1);
        assert_eq!(self.new.stats()["incremental_metadata"], true);
        self.compare();
        self.reopen();
    }
    fn compare(&self) {
        let a = self.old.export_snapshot().unwrap();
        let b = self.new.export_snapshot().unwrap();
        assert!(
            a == b,
            "different canonical snapshots at {}",
            self.old.applied_index()
        );
        println!(
            "META_COMPARE:{}",
            json!({"index":self.old.applied_index(),"bytes":a.len(),"sha256":format!("{:x}",Sha256::digest(a))})
        );
    }
    fn step(&mut self, command: Value) -> Result<Value, String> {
        let at = self.old.applied_index() + 1;
        let old = stable(self.old.apply(at, &command).unwrap());
        let new = stable(self.new.apply(at, &command).unwrap());
        assert_eq!(old, new, "response mismatch at {at}");
        self.compare();
        new
    }
    fn reopen(&mut self) {
        let blank = Engine::open(self.root.path().join("empty")).unwrap();
        drop(std::mem::replace(&mut self.new, blank));
        self.new = Engine::open(self.root.path().join("new")).unwrap();
        assert_eq!(self.new.stats()["incremental_metadata"], true);
        self.compare();
    }
}

#[test]
fn legacy_guarded_and_overlay_upgrades_with_pins_and_snapshot_replacement() {
    for mode in ["legacy", "guarded", "overlay", "pinned"] {
        let mut p = Pair::seed();
        if mode == "overlay" {
            p.old.migrate_incremental().unwrap();
            p.new.migrate_incremental().unwrap();
        }
        let mut op = guarded(ADD, 3, 111);
        if mode == "legacy" {
            op["guarded_request"] = json!(false);
        }
        let first = p.step(op.clone()).unwrap();
        if mode == "pinned" {
            p.step(tx("BEGIN")).unwrap();
            p.step(tx("SAVEPOINT old")).unwrap();
            p.step(tx(ADD)).unwrap();
        }
        p.migrate();
        assert_eq!(p.step(op).unwrap(), first);
        if mode == "pinned" {
            p.step(tx("ROLLBACK TO old")).unwrap();
            p.step(tx("COMMIT")).unwrap();
        }
        p.old.enable_incremental();
        p.step(sql("UPDATE ledger SET label='new' WHERE id=1"))
            .unwrap();
        p.step(tx("BEGIN")).unwrap();
        p.step(tx("SAVEPOINT here")).unwrap();
        p.step(tx(ADD)).unwrap();
        p.step(tx("SAVEPOINT here")).unwrap();
        p.step(tx("UPDATE ledger SET label='two' WHERE id=1"))
            .unwrap_err();
        p.reopen();
        p.step(tx("ROLLBACK TO here")).unwrap();
        p.step(tx("RELEASE here")).unwrap();
        p.step(tx("ROLLBACK TO here")).unwrap();
        p.step(tx("COMMIT")).unwrap();
        p.step(sql("CREATE TABLE other (id INTEGER PRIMARY KEY)"))
            .unwrap();
        p.step(sql("INSERT INTO other VALUES (1)")).unwrap();
        p.step(sql("DELETE FROM ledger WHERE id=2")).unwrap();
        let mut follower = Pair::seed();
        follower.step(sql(ADD)).unwrap();
        follower.migrate();
        follower.step(tx("BEGIN")).unwrap();
        follower.step(tx("SAVEPOINT before")).unwrap();
        for change in [tx("BEGIN"), tx("SAVEPOINT later"), tx(ADD), tx("COMMIT")] {
            p.step(change).unwrap();
            let index = p.old.applied_index();
            let snap = p.old.export_snapshot().unwrap();
            follower.old.install_snapshot(index, &snap).unwrap();
            follower.new.install_snapshot(index, &snap).unwrap();
            follower.compare();
            follower.reopen();
        }
        follower.step(sql(ADD)).unwrap();
        follower.reopen();
    }
}

#[test]
fn fifo_bounds_first_expiry_retained_error_and_mixed_retries() {
    let mut p = Pair::seed();
    p.old.migrate_incremental().unwrap();
    p.new.migrate_incremental().unwrap();
    p.migrate();
    assert!(p
        .step(guarded(ADD, 2, 1))
        .unwrap_err()
        .starts_with("REQUEST_EXPIRED"));
    assert!(p
        .step(guarded(ADD, 4 + 128, 2))
        .unwrap_err()
        .starts_with("REQUEST_ID_WINDOW_TOO_FAR"));
    let first = guarded(ADD, 5 + 127, 3);
    p.step(first.clone()).unwrap();
    let fail = guarded("INSERT INTO ledger VALUES (3,'two',0)", 6, 4);
    let violation = p.step(fail.clone()).unwrap_err();
    assert!(violation.contains("unique violation"));
    for i in 7..=132 {
        let mut cmd = guarded(ADD, i, i);
        if i % 2 == 0 {
            cmd["guarded_request"] = json!(false);
            cmd["request_id"] = json!(format!("old-{i}"));
        }
        p.step(cmd).unwrap();
    }
    p.reopen();
    assert_eq!(p.new.applied_index(), 132);
    p.step(guarded(ADD, 133, 133)).unwrap(); // first+128, first possible eviction
    assert!(p.step(first).unwrap_err().starts_with("REQUEST_EXPIRED"));
    p.step(sql("DELETE FROM ledger WHERE id=2")).unwrap();
    p.reopen();
    assert_eq!(p.step(fail.clone()).unwrap_err(), violation);
    let mut conflict = fail.clone();
    conflict["sql"] = json!(ADD);
    assert!(p.step(conflict).unwrap_err().contains("reused"));
    p.step(sql(fail["sql"].as_str().unwrap())).unwrap(); // same SQL now succeeds
    p.step(guarded(ADD, 140, 140)).unwrap();
    assert!(p.step(fail).unwrap_err().starts_with("REQUEST_EXPIRED"));
    p.reopen();
}

#[test]
fn simultaneous_expirations_displace_more_than_a_full_history() {
    let mut p = Pair::seed();
    p.migrate();
    for i in 3..=130 {
        p.step(json!({"type":"sql","sql":"BEGIN","tx":format!("pin-{i}"),"timeout_entries":132-i}))
            .unwrap();
    }
    p.step(sql(ADD)).unwrap();
    p.reopen();
    assert_eq!(p.new.stats()["active"].as_array().unwrap().len(), 128);
    p.step(sql(ADD)).unwrap();
    assert_eq!(p.new.stats()["expired"], 128);
    assert_eq!(p.new.stats()["history"].as_array().unwrap().len(), 64);
    p.reopen();
    for _ in 0..66 {
        p.step(sql(ADD)).unwrap();
    }
    p.new.checkpoint().unwrap();
    p.reopen();
}

#[cfg(unix)]
#[test]
fn checkpoint_generation_pins_metadata_and_replays_both_fifo_ends() {
    let mut p = Pair::seed();
    p.old.migrate_incremental().unwrap();
    p.new.migrate_incremental().unwrap();
    p.migrate();
    p.new.enable_checkpoint_generations().unwrap();
    let first = guarded(ADD, 3, 3);
    p.step(first.clone()).unwrap();
    for i in 4..=130 {
        p.step(guarded(ADD, i, i)).unwrap();
    }
    let cut = p.new.stats()["storage"]["sequence"].as_u64().unwrap();
    let capture = p
        .new
        .begin_checkpoint_generation(Default::default())
        .unwrap();
    let worker = std::thread::spawn(move || capture.build());
    let latest = guarded(ADD, 131, 131);
    let retained = p.step(latest.clone()).unwrap();
    let result = p
        .new
        .publish_checkpoint_generation(worker.join().unwrap().unwrap())
        .unwrap();
    assert_eq!(result.checkpoint_sequence, cut);
    assert_eq!(result.retained_suffix_frames, 1);
    p.reopen();
    assert!(p.step(first).unwrap_err().starts_with("REQUEST_EXPIRED"));
    assert_eq!(p.step(latest).unwrap(), retained);
    p.reopen();
}

#[test]
fn reject_missing_mixed_stale_or_extra_metadata_and_results() {
    for bad in [
        "missing", "mixed", "orphan", "stale", "extra", "result", "moved",
    ] {
        let mut p = Pair::seed();
        p.migrate();
        p.step(guarded(ADD, 3, 3)).unwrap();
        let path = p.root.path().join("new");
        drop(p.new);
        let mut store = Store::open(&path).unwrap();
        let mut receipt = store.prefix(b"tx/meta/4/r").unwrap().pop().unwrap();
        let changes = match bad {
            "missing" => vec![(receipt.0, None)],
            "mixed" => vec![(b"tx/state/2".to_vec(), Some(b"{}".to_vec()))],
            "orphan" => vec![(b"tx/state/4".to_vec(), None)],
            "extra" => vec![(b"tx/meta/5/extra".to_vec(), Some(vec![]))],
            "stale" => vec![(b"tx/meta/4/a".to_vec(), Some(b"[2,true,0,3]".to_vec()))],
            "result" => vec![(b"tx/result/4".to_vec(), Some(b"{}".to_vec()))],
            _ => {
                let old = receipt.0.clone();
                *receipt.0.last_mut().unwrap() = 4;
                vec![(old, None), (receipt.0, Some(receipt.1))]
            }
        };
        store.apply(&changes).unwrap();
        drop(store);
        assert!(Engine::open(path).is_err(), "accepted {bad}");
    }
}
