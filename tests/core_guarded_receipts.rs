//! Public-Engine regressions for P0.1. Uses actual ephemeral WAL/fence files,
//! independent expected SQL rows, and snapshot transfer between two stores.
//! Live consensus, network authentication, and power-cut tests are separate.
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use titan::tx::Engine;

const PLUS: &str = "UPDATE accounts SET amount=amount+7 WHERE id=1";
const ALT: &str = "UPDATE accounts SET amount=amount+19 WHERE id=1";
const ROWS: &str = "SELECT id, amount FROM accounts ORDER BY id";

fn sql(text: &str) -> Value {
    json!({"type":"sql","sql":text,"params":[]})
}

fn tagged(text: &str, id: &str) -> Value {
    let mut command = sql(text);
    command["request_id"] = json!(id);
    command
}

fn token(deadline: u64, nonce: u128) -> String {
    format!("r1.{deadline}.{nonce:032x}")
}

fn guarded(text: &str, id: &str) -> Value {
    let mut command = tagged(text, id);
    command["guarded_request"] = json!(true);
    command
}

fn step(db: &mut Engine, cmd: &Value) -> Result<Value, String> {
    let at = db.applied_index().checked_add(1).unwrap();
    let result = db.apply(at, cmd).expect("engine storage/recovery failure");
    assert_eq!(
        db.applied_index(),
        at,
        "logical outcomes must apply a Raft log slot"
    );
    result
}

fn seed() -> (TempDir, Engine) {
    let dir = tempdir().unwrap();
    let mut db = Engine::open(dir.path()).unwrap();
    step(
        &mut db,
        &sql("CREATE TABLE accounts (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)"),
    )
    .unwrap();
    step(&mut db, &sql("INSERT INTO accounts VALUES (1,100),(2,200)")).unwrap();
    assert_eq!(db.applied_index(), 2);
    check(&db, 100, 2);
    (dir, db)
}

fn check(db: &Engine, amount: i64, committed: u64) {
    let actual = db.read_committed(&sql(ROWS)).unwrap();
    assert_eq!(actual["rows"], json!([[1, amount], [2, 200]]));
    assert_eq!(db.stats()["committed"], committed);
}

fn stable_result(mut reply: Value) -> Value {
    if let Some(plan) = reply.get_mut("plan").and_then(Value::as_array_mut) {
        for step in plan {
            if let Some(obj) = step.as_object_mut() {
                obj.remove("elapsed_us");
            }
        }
    }
    reply
}

#[test]
fn guarded_receipt_replays_identical_result_and_rejects_changed_payload_after_wal_reopen() {
    let (dir, mut db) = seed();
    let id = token(40, 0x11);
    let same = guarded(PLUS, &id);
    let altered = guarded(ALT, &id);
    let first = stable_result(step(&mut db, &same).unwrap());
    assert_eq!(first["affected"], 1);
    let first_index = db.applied_index();
    let sql_version = db.stats()["version"].clone();
    check(&db, 107, 3);

    // Reopen the real acknowledged frame without creating a checkpoint.
    assert!(
        std::fs::metadata(dir.path().join("titan.wal"))
            .unwrap()
            .len()
            > 0
    );
    drop(db);
    let mut db = Engine::open(dir.path()).unwrap();
    assert_eq!(db.applied_index(), first_index);

    // Replaying the original log slot must not be another SQL mutation.
    assert_eq!(db.apply(first_index, &same).unwrap().unwrap(), first);
    assert_eq!(db.applied_index(), first_index);
    // A client retry is a newly committed Raft slot.
    assert_eq!(step(&mut db, &same).unwrap(), first);
    let error = step(&mut db, &altered).unwrap_err();
    assert!(error.contains("reused"), "{error}");
    assert_eq!(db.stats()["version"], sql_version);
    check(&db, 107, 3);
}

#[test]
fn evicted_guarded_receipt_stays_expired_after_snapshot_and_reopen() {
    let (source_dir, mut db) = seed();
    let id = token(35, 0x22);
    let same = guarded(PLUS, &id);
    let original = stable_result(step(&mut db, &same).unwrap());
    assert_eq!(original["affected"], 1);
    let first_index = db.applied_index();
    for i in 0..129 {
        let reply = step(&mut db, &tagged(ROWS, &format!("independent-{i}"))).unwrap();
        assert_eq!(reply["rows"], json!([[1, 107], [2, 200]]));
    }
    assert!(db.applied_index() > 35);
    let sql_version = db.stats()["version"].clone();
    let expired = step(&mut db, &same).unwrap_err();
    assert!(expired.starts_with("REQUEST_EXPIRED"), "{expired}");
    check(&db, 107, 3);
    assert_eq!(db.stats()["version"], sql_version);

    // Both WAL-only reopen of the source and atomic snapshot install on a
    // fresh store recover all earlier SQL state, but cannot execute this ID.
    let boundary = db.applied_index();
    let image = db.export_snapshot().unwrap();
    drop(db);
    let mut source = Engine::open(source_dir.path()).unwrap();
    assert_eq!(source.applied_index(), boundary);
    assert!(step(&mut source, &same)
        .unwrap_err()
        .starts_with("REQUEST_EXPIRED"));
    check(&source, 107, 3);

    let received_dir = tempdir().unwrap();
    let mut received = Engine::open(received_dir.path()).unwrap();
    received.install_snapshot(boundary, &image).unwrap();
    assert_eq!(received.export_snapshot().unwrap(), image);
    received.checkpoint().unwrap();
    drop(received);
    let mut received = Engine::open(received_dir.path()).unwrap();
    assert_eq!(received.applied_index(), boundary);
    // Replaying an older already-applied index may be rejected using its
    // generic code, but must never rebuild the receipt or invoke SQL.
    assert!(received.apply(first_index, &same).unwrap().is_err());
    assert_eq!(received.applied_index(), boundary);
    assert!(step(&mut received, &same)
        .unwrap_err()
        .starts_with("REQUEST_EXPIRED"));
    assert!(step(&mut received, &guarded(ALT, &id))
        .unwrap_err()
        .starts_with("REQUEST_EXPIRED"));
    assert_eq!(received.stats()["version"], sql_version);
    check(&received, 107, 3);

    // A new guarded identity at the current index still works.
    let next = received.applied_index() + 1;
    let fresh = guarded(ALT, &token(next, 0x23));
    assert_eq!(step(&mut received, &fresh).unwrap()["affected"], 1);
    check(&received, 126, 4);
}

#[test]
fn first_guarded_admission_checks_both_inclusive_deadline_and_maximum_horizon() {
    struct Boundary {
        delta: i64,
        accepted: bool,
    }
    // A valid first application can occur at the exact deadline, not at
    // deadline + 1. A maximum lookahead of 127 bounds the cache safety proof.
    for (i, b) in [
        Boundary {
            delta: -1,
            accepted: false,
        },
        Boundary {
            delta: 0,
            accepted: true,
        },
        Boundary {
            delta: 127,
            accepted: true,
        },
        Boundary {
            delta: 128,
            accepted: false,
        },
    ]
    .into_iter()
    .enumerate()
    {
        let (_dir, mut db) = seed();
        let at = db.applied_index() + 1;
        let deadline = at.checked_add_signed(b.delta).unwrap();
        let cmd = guarded(PLUS, &token(deadline, i as u128 + 1));
        let result = step(&mut db, &cmd);
        if b.accepted {
            assert_eq!(result.unwrap()["affected"], 1, "delta={}", b.delta);
            check(&db, 107, 3);
        } else {
            let error = result.unwrap_err();
            let expected = if b.delta < 0 {
                "REQUEST_EXPIRED"
            } else {
                "REQUEST_ID_WINDOW_TOO_FAR"
            };
            assert!(error.starts_with(expected), "{error}");
            check(&db, 100, 2);
        }
    }
}

#[test]
fn unmarked_r1_literal_is_not_treated_as_a_guarded_deadline() {
    let (_dir, mut db) = seed();
    let id = token(1, 0x31); // Already expired at the next apply index.
    let legacy = tagged(PLUS, &id);
    let guarded_same_display_id = guarded(PLUS, &id);
    assert_eq!(step(&mut db, &legacy).unwrap()["affected"], 1);
    let error = step(&mut db, &guarded_same_display_id).unwrap_err();
    assert!(error.starts_with("REQUEST_EXPIRED"), "{error}");
    // The logical guarded failure must not invalidate the unmarked entry.
    assert_eq!(step(&mut db, &legacy).unwrap()["affected"], 1);
    check(&db, 107, 3);
}

#[test]
fn guarded_upgrade_reads_the_exact_legacy_snapshot() {
    use sha2::{Digest, Sha256};

    let (_source_dir, mut db) = seed();
    let legacy = tagged(PLUS, "legacy-receipt");
    let expected = stable_result(step(&mut db, &legacy).unwrap());
    assert_eq!(expected["affected"], 1);
    let at = db.applied_index();
    let legacy_snapshot = db.export_snapshot().unwrap();
    assert!(legacy_snapshot.starts_with(b"TITNSM01"));
    // The full canonical snapshot (not its self-stored checksum) from the
    // frozen pre-guard Aeternum source, with these same three SQL entries.
    let digest = format!("{:x}", Sha256::digest(&legacy_snapshot));
    assert_eq!(
        digest,
        "2b1db58628f0c8f426bd3f2207b601bd19cdb0c4be0ee39817435b3ff9b68232"
    );

    let target_dir = tempdir().unwrap();
    let mut target = Engine::open(target_dir.path()).unwrap();
    target.install_snapshot(at, &legacy_snapshot).unwrap();
    assert_eq!(target.export_snapshot().unwrap(), legacy_snapshot);
    assert_eq!(step(&mut target, &legacy).unwrap(), expected);
    check(&target, 107, 3);

    // Changing the metadata format with the first guarded receipt is atomic
    // and leaves the older retained legacy result available.
    let now = target.applied_index() + 1;
    let new = guarded(ALT, &token(now, 0x41));
    assert_eq!(step(&mut target, &new).unwrap()["affected"], 1);
    assert!(target.export_snapshot().unwrap().starts_with(b"TITNSM02"));
    drop(target);
    let mut target = Engine::open(target_dir.path()).unwrap();
    assert_eq!(step(&mut target, &legacy).unwrap(), expected);
    // This committed retry occurs after the deadline, but the result is
    // retained. It must replay, not expire, conflict, or execute again.
    assert_eq!(step(&mut target, &new).unwrap()["affected"], 1);
    check(&target, 126, 4);
}

#[test]
fn retained_guarded_receipt_survives_transfer_and_recipient_reopen() {
    let (_source_dir, mut source) = seed();
    let id = token(35, 0x55);
    let same = guarded(PLUS, &id);
    let first = stable_result(step(&mut source, &same).unwrap());
    assert_eq!(first["affected"], 1);
    let index = source.applied_index();
    let bytes = source.export_snapshot().unwrap();
    assert!(bytes.starts_with(b"TITNSM02"));

    let dest = tempdir().unwrap();
    let mut node = Engine::open(dest.path()).unwrap();
    node.install_snapshot(index, &bytes).unwrap();
    node.checkpoint().unwrap();
    drop(node);
    let mut node = Engine::open(dest.path()).unwrap();
    assert_eq!(node.export_snapshot().unwrap(), bytes);
    let ver = node.stats()["version"].clone();
    assert_eq!(step(&mut node, &same).unwrap(), first);
    assert!(step(&mut node, &guarded(ALT, &id))
        .unwrap_err()
        .contains("reused"));
    assert_eq!(node.stats()["version"], ver);
    check(&node, 107, 3);

    let (_old_dir, mut old) = seed();
    while old.applied_index() < node.applied_index() + 1 {
        step(&mut old, &sql(ROWS)).unwrap();
    }
    let old_snapshot = old.export_snapshot().unwrap();
    assert!(old_snapshot.starts_with(b"TITNSM01"));
    assert!(node
        .install_snapshot(old.applied_index(), &old_snapshot)
        .is_err());
    check(&node, 107, 3);
}
