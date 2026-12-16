use super::history::{self, Op, Registers, Tx, Verdict};
use super::*;
use std::fs;
use tempfile::{tempdir, TempDir};

const ALL: &str = "SELECT id, amount FROM accounts ORDER BY id";
const INC: &str = "UPDATE accounts SET amount=amount+1 WHERE id=1";

fn cmd(tx: &str, text: &str) -> Value {
    let mut query = json!({"type":"sql","sql":text});
    if !tx.is_empty() {
        query["tx"] = tx.into();
    }
    query
}

fn step(db: &mut Engine, cmd: &Value) -> Outcome {
    db.apply(db.applied_index() + 1, cmd)
        .expect("committed entry IO")
}

fn exec(db: &mut Engine, tx: &str, text: &str) -> Value {
    step(db, &cmd(tx, text)).unwrap_or_else(|e| panic!("{tx}: {text}: {e}"))
}

fn accounts() -> (TempDir, Engine) {
    let dir = tempdir().unwrap();
    let mut db = Engine::open(dir.path()).unwrap();
    exec(
        &mut db,
        "",
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)",
    );
    exec(&mut db, "", "INSERT INTO accounts VALUES (1,10),(2,20)");
    (dir, db)
}

#[test]
fn dirty_nonrepeatable_and_phantom_reads() {
    let (_dir, mut db) = accounts();
    exec(&mut db, "writer", "BEGIN");
    exec(&mut db, "writer", INC);
    exec(&mut db, "writer", "INSERT INTO accounts VALUES (3,30)");
    assert_eq!(
        exec(&mut db, "writer", ALL)["rows"],
        json!([[1, 11], [2, 20], [3, 30]])
    );
    exec(&mut db, "reader", "BEGIN");
    assert_eq!(
        exec(&mut db, "reader", ALL)["rows"],
        json!([[1, 10], [2, 20]])
    );
    exec(&mut db, "writer", "COMMIT");
    assert_eq!(
        exec(&mut db, "reader", ALL)["rows"],
        json!([[1, 10], [2, 20]])
    );
    assert_eq!(
        exec(&mut db, "", ALL)["rows"],
        json!([[1, 11], [2, 20], [3, 30]])
    );
    assert_eq!(db.stats()["versions"], 2);
    exec(&mut db, "reader", "COMMIT");
    assert_eq!(db.stats()["versions"], 1);
    assert_eq!(db.store.prefix(b"tx/image/").unwrap().len(), 1);
}

#[test]
fn lost_update_conflict_is_durable_and_retry_resnapshots() {
    let (dir, mut db) = accounts();
    for tx in ["a", "b"] {
        exec(&mut db, tx, "BEGIN;");
        exec(&mut db, tx, INC);
    }
    exec(&mut db, "a", "COMMIT;");
    let reject = json!({"type":"sql","sql":"COMMIT","tx":"b","request_id":"b-commit"});
    let err = step(&mut db, &reject).unwrap_err();
    assert!(err.starts_with("40001"), "{err}");
    let failed_index = db.applied_index();
    drop(db);
    let mut db = Engine::open(dir.path()).unwrap();
    assert_eq!(db.applied_index(), failed_index);
    assert_eq!(step(&mut db, &reject), Err(err));
    assert_eq!(db.stats()["conflicts"], 1);
    exec(&mut db, "b", "BEGIN");
    exec(&mut db, "b", INC);
    exec(&mut db, "b", "COMMIT");
    assert_eq!(exec(&mut db, "", ALL)["rows"], json!([[1, 12], [2, 20]]));
}

#[test]
fn write_skew_disjoint_keys_and_serial_history() {
    let (_dir, mut db) = accounts();
    let mut observed = vec![];
    for (name, row) in [("a", 1), ("b", 2)] {
        exec(&mut db, name, "BEGIN TRANSACTION");
        let vals = exec(&mut db, name, ALL);
        let mut ops = vec![];
        for pair in vals["rows"].as_array().unwrap() {
            ops.push(Op::Read(pair[0].to_string(), pair[1].as_i64()));
        }
        exec(
            &mut db,
            name,
            &format!("UPDATE accounts SET amount=0 WHERE id={row}"),
        );
        ops.push(Op::Write(row.to_string(), Some(0)));
        observed.push(Tx {
            id: name.into(),
            start: db.applied_index() - 2,
            finish: 0,
            committed: false,
            ops,
        });
    }
    for tx in &mut observed {
        let out = step(&mut db, &cmd(&tx.id, "COMMIT"));
        tx.finish = db.applied_index();
        tx.committed = out.is_ok();
        if let Err(e) = out {
            assert!(e.starts_with("40001"), "{e}");
        }
    }
    assert!(observed[0].committed && !observed[1].committed);
    let start = Registers::from([("1".into(), 10), ("2".into(), 20)]);
    let final_rows = exec(&mut db, "", ALL);
    let after = final_rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r[0].to_string(), r[1].as_i64().unwrap()))
        .collect();
    assert!(matches!(
        history::verify(&start, &observed, Some(&after), true, 100),
        Verdict::Serializable { .. }
    ));
    // Feed the oracle a counterfactual faulty implementation as a negative control.
    observed[1].committed = true;
    match history::verify(&start, &observed, None, true, 100) {
        Verdict::Violation {
            prefix, mismatches, ..
        } => {
            assert_eq!(prefix.len(), 1);
            assert!(mismatches[0].contains("serial value"));
        }
        other => panic!("verifier missed write skew: {other:?}"),
    }
}

#[test]
fn savepoints_recover_through_checkpoints_and_statement_failures() {
    let (dir, mut db) = accounts();
    exec(&mut db, "t", "BEGIN");
    exec(&mut db, "t", "SAVEPOINT before");
    exec(&mut db, "t", INC);
    exec(&mut db, "t", "SAVEPOINT Before");
    exec(&mut db, "t", INC);
    assert!(step(
        &mut db,
        &cmd("t", "INSERT INTO accounts VALUES (3,30),(1,0)")
    )
    .is_err());
    assert!(step(&mut db, &cmd("t", ALL))
        .unwrap_err()
        .starts_with("25P02"));
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Engine::open(dir.path()).unwrap();
    exec(&mut db, "t", "ROLLBACK TO SAVEPOINT before");
    assert_eq!(exec(&mut db, "t", ALL)["rows"], json!([[1, 11], [2, 20]]));
    exec(&mut db, "t", "RELEASE before");
    exec(&mut db, "t", "ROLLBACK TO before");
    assert_eq!(exec(&mut db, "t", ALL)["rows"], json!([[1, 10], [2, 20]]));
    exec(&mut db, "t", "RELEASE SAVEPOINT before");
    exec(&mut db, "t", "COMMIT");
    assert_eq!(db.stats()["versions"], 1);
}

#[test]
fn statement_and_transaction_atomicity() {
    let (_dir, mut db) = accounts();
    let bad_insert = "INSERT INTO accounts VALUES (3,30),(1,0)";
    assert!(step(&mut db, &cmd("", bad_insert)).is_err());
    exec(&mut db, "t", "BEGIN");
    exec(&mut db, "t", INC);
    assert!(step(&mut db, &cmd("t", bad_insert)).is_err());
    assert!(step(&mut db, &cmd("t", "COMMIT"))
        .unwrap_err()
        .starts_with("25P02"));
    assert_eq!(exec(&mut db, "", ALL)["rows"], json!([[1, 10], [2, 20]]));
    exec(&mut db, "t", "BEGIN");
    exec(&mut db, "t", "DROP TABLE accounts");
    exec(&mut db, "t", "CANCEL");
    assert!(step(&mut db, &cmd("t", INC)).is_err());
    assert_eq!(exec(&mut db, "", ALL)["rows"], json!([[1, 10], [2, 20]]));
}

#[test]
fn deterministic_expiry_and_lease_reclamation() {
    let (dir, mut db) = accounts();
    let mut c = cmd("t", "BEGIN");
    c["timeout_entries"] = json!(3);
    step(&mut db, &c).unwrap();
    exec(&mut db, "t", INC);
    drop(db);
    let mut db = Engine::open(dir.path()).unwrap();
    step(&mut db, &Value::Null).unwrap();
    let e = step(&mut db, &cmd("t", "COMMIT")).unwrap_err();
    assert!(e.starts_with("25P01"), "{e}");
    assert_eq!(exec(&mut db, "", ALL)["rows"], json!([[1, 10], [2, 20]]));
    assert_eq!(db.stats()["expired"], 1);
    assert_eq!(db.stats()["versions"], 1);
}

#[test]
fn replay_after_crash_before_commit_fence() {
    // Reconstruct crash cuts of a real commit WAL frame, including the instant
    // *after* its durable footer but before advancing the sequence fence.
    let (dir, mut db) = accounts();
    exec(&mut db, "t", "BEGIN");
    exec(&mut db, "t", INC);
    exec(
        &mut db,
        "t",
        "UPDATE accounts SET amount=amount-1 WHERE id=2",
    );
    let before = db.applied_index();
    let wal = dir.path().join("titan.wal");
    let pre_len = fs::metadata(&wal).unwrap().len() as usize;
    let fence = fs::read(dir.path().join("titan.meta")).unwrap();
    let mut commit = cmd("t", "COMMIT");
    commit["request_id"] = "xfer-1".into();
    let ack = step(&mut db, &commit).unwrap();
    drop(db);
    let all = fs::read(wal).unwrap();
    let len = all.len() - pre_len;
    for cut in [0, 1, 31, 32, len / 2, len - 1, len] {
        let copy = tempdir().unwrap();
        fs::write(copy.path().join("titan.meta"), &fence).unwrap();
        fs::write(copy.path().join("titan.wal"), &all[..pre_len + cut]).unwrap();
        let mut recovered = Engine::open(copy.path()).unwrap();
        let complete = cut == len;
        assert_eq!(recovered.applied_index(), before + u64::from(complete));
        assert_eq!(recovered.state.active.contains_key("t"), !complete);
        // Replay the same committed Raft index: either reapply or return receipt.
        assert_eq!(
            recovered.apply(before + 1, &commit).unwrap(),
            Ok(ack.clone())
        );
        assert_eq!(
            exec(&mut recovered, "", ALL)["rows"],
            json!([[1, 11], [2, 19]])
        );
        assert_eq!(recovered.stats()["committed"], 3);
    }
}

#[test]
fn concurrent_writers_same_snapshot_exactly_one_publishes() {
    use std::sync::{Arc, Barrier, Mutex};
    let (_dir, db) = accounts();
    let db = Arc::new(Mutex::new(db));
    let barrier = Arc::new(Barrier::new(6));
    let writers: Vec<_> = (0..6)
        .map(|id| {
            let db = db.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let name = format!("writer{id}");
                exec(&mut db.lock().unwrap(), &name, "BEGIN");
                exec(&mut db.lock().unwrap(), &name, INC);
                barrier.wait();
                step(&mut db.lock().unwrap(), &cmd(&name, "COMMIT"))
            })
        })
        .collect();
    let effects: Vec<_> = writers.into_iter().map(|w| w.join().unwrap()).collect();
    assert_eq!(effects.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        effects
            .iter()
            .filter_map(|r| r.as_ref().err())
            .filter(|s| s.starts_with("40001"))
            .count(),
        5
    );
    assert_eq!(
        exec(&mut db.lock().unwrap(), "", ALL)["rows"],
        json!([[1, 11], [2, 20]])
    );
}

#[test]
fn idempotent_receipts_are_scoped_to_payload_and_survive_restart() {
    let (dir, mut db) = accounts();
    let mut add = cmd("", INC);
    add["request_id"] = "once".into();
    assert_eq!(step(&mut db, &add).unwrap()["affected"], 1);
    let last = db.applied_index();
    assert!(db.apply(last + 2, &add).is_err());
    assert_eq!(db.applied_index(), last);
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Engine::open(dir.path()).unwrap();
    assert_eq!(db.apply(last, &add).unwrap().unwrap()["affected"], 1);
    assert_eq!(step(&mut db, &add).unwrap()["affected"], 1);
    let mut changed = add.clone();
    changed["sql"] = "DELETE FROM accounts".into();
    assert!(step(&mut db, &changed).unwrap_err().contains("reused"));
    assert_eq!(exec(&mut db, "", ALL)["rows"], json!([[1, 11], [2, 20]]));
}

#[test]
fn history_oracle_distinguishes_strict_order_budget_abort_and_ranges() {
    let empty = Registers::new();
    let mut operations = vec![
        Tx {
            id: "writer".into(),
            start: 1,
            finish: 2,
            committed: true,
            ops: vec![Op::Write("a".into(), Some(1))],
        },
        Tx {
            id: "reader".into(),
            start: 3,
            finish: 4,
            committed: true,
            ops: vec![Op::Range("a".into(), "z".into(), empty.clone())],
        },
    ];
    assert!(matches!(
        history::verify(&empty, &operations, None, true, 100),
        Verdict::Violation { .. }
    ));
    assert!(matches!(
        history::verify(&empty, &operations, None, false, 100),
        Verdict::Serializable { .. }
    ));
    assert!(matches!(
        history::verify(&empty, &operations, None, true, 1),
        Verdict::Inconclusive { .. }
    ));
    operations[0].committed = false;
    assert!(matches!(
        history::verify(&empty, &operations, Some(&empty), true, 100),
        Verdict::Serializable { .. }
    ));
}

#[test]
fn replica_digest_excludes_private_changes_and_local_timings() {
    let (a_dir, mut a) = accounts();
    let (_b_dir, mut b) = accounts();
    let original = a.stats()["data_sha256"].clone();
    assert_eq!(original.as_str().unwrap().len(), 64);
    assert_eq!(original, b.stats()["data_sha256"]);
    exec(&mut a, "a", "BEGIN");
    exec(&mut a, "a", INC);
    assert_eq!(a.stats()["data_sha256"], original);
    exec(&mut a, "a", "COMMIT");
    assert_ne!(a.stats()["data_sha256"], original);
    exec(&mut b, "", INC);
    assert_eq!(a.stats()["data_sha256"], b.stats()["data_sha256"]);
    drop(a);
    let reopened = Engine::open(a_dir.path()).unwrap();
    assert_eq!(reopened.stats()["data_sha256"], b.stats()["data_sha256"]);
}

#[test]
fn tag_eviction_reclaims_receipts() {
    let (_dir, mut e) = accounts();
    for i in 0..=RETRIES {
        let mut read = cmd("", ALL);
        read["request_id"] = format!("request{i}").into();
        step(&mut e, &read).unwrap();
    }
    assert_eq!(e.state.receipts.len(), RETRIES);
    assert_eq!(e.store.prefix(b"tx/result/").unwrap().len(), RETRIES);
    assert_eq!(e.state.receipts[0].id, "request1");
    assert!(e.store.try_get(&result_key(3)).unwrap().is_none());
}

#[test]
fn seeded_five_client_sql_histories_match_independent_serial_oracle() {
    use rand::{Rng, SeedableRng};
    // Test the production decision function directly. WAL and crash behavior
    // are independently covered by replay_after_crash_before_commit_fence.
    for seed in 0..256 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let mut s = State::default();
        let mut images = Images::from([(0, Arc::new(Database::default()))]);
        let mut apply = |id: &str, statement: &str| {
            s.applied += 1;
            s.expire();
            s.execute(&cmd(id, statement), &mut images)
        };
        apply(
            "",
            "CREATE TABLE kv (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)",
        )
        .unwrap();
        apply("", "INSERT INTO kv VALUES (1,10),(2,20)").unwrap();
        let mut history: Vec<_> = (0..5)
            .map(|i| Tx {
                id: format!("t{i}"),
                start: 0,
                finish: 0,
                committed: false,
                ops: vec![],
            })
            .collect();
        let mut stage = vec![0; history.len()];
        for tick in 1..=4 * history.len() {
            let ready: Vec<usize> = (0..history.len()).filter(|&i| stage[i] < 4).collect();
            let i = ready[rng.gen_range(0..ready.len())];
            let tx = &mut history[i];
            let id = &tx.id;
            match stage[i] {
                0 => {
                    tx.start = tick as u64;
                    apply(id, "BEGIN").unwrap();
                }
                1 => {
                    let key = rng.gen_range(1..=2);
                    let read = apply(id, &format!("SELECT amount FROM kv WHERE id={key}")).unwrap();
                    let value = read["rows"][0][0].as_i64().unwrap();
                    tx.ops.push(Op::Read(key.to_string(), Some(value)));
                }
                2 => {
                    let key = rng.gen_range(1..=2);
                    let value = rng.gen_range(0i64..10000);
                    apply(id, &format!("UPDATE kv SET amount={value} WHERE id={key}")).unwrap();
                    tx.ops.push(Op::Write(key.to_string(), Some(value)));
                }
                _ => {
                    tx.finish = tick as u64;
                    if rng.gen_bool(0.2) {
                        apply(id, "ROLLBACK").unwrap();
                    } else {
                        match apply(id, "COMMIT") {
                            Ok(_) => tx.committed = true,
                            Err(err) => assert!(err.starts_with("40001"), "{err}"),
                        }
                    }
                }
            };
            stage[i] += 1;
        }
        let rows = apply("", "SELECT id, amount FROM kv ORDER BY id").unwrap();
        let after = rows["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| (r[0].to_string(), r[1].as_i64().unwrap()))
            .collect();
        let initial = Registers::from([("1".into(), 10), ("2".into(), 20)]);
        let result = history::verify(&initial, &history, Some(&after), true, 1000);
        assert!(
            matches!(result, Verdict::Serializable { .. }),
            "seed={seed} verdict={result:?} history={history:?}"
        );
    }
}

#[test]
fn recovery_rejects_a_checksummed_image_with_a_bad_primary_mapping() {
    // Fault injected entirely inside a disposable test directory.
    let (dir, mut db) = accounts();
    let key = image_key(db.state.head);
    let mut image: Value = decode(&required(&db.store, &key).unwrap()).unwrap();
    let table = image["tables"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    let row = table["rows"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    row[0] = json!(999);
    db.store
        .apply(&[(key, Some(encode(&image).unwrap()))])
        .unwrap();
    drop(db);
    match Engine::open(dir.path()) {
        Err(err) => assert!(err.to_string().contains("primary key mismatch"), "{err}"),
        Ok(_) => panic!("a row under an inconsistent primary key was accepted"),
    }
}

#[test]
fn phase5_snapshot_budget_preserves_canonical_bytes_and_keeps_writers_live() {
    let (_dir, mut db) = accounts();
    exec(&mut db, "old", "BEGIN");
    exec(&mut db, "old", "SAVEPOINT first");
    exec(&mut db, "", INC);
    // Compare with the pre-Aeternum canonical format, not a second invocation
    // of the new bounded exporter.
    let mut prior = SNAP_MAGIC.to_vec();
    let mut append = |b: &[u8]| {
        prior.extend_from_slice(&(b.len() as u64).to_le_bytes());
        prior.extend_from_slice(b);
    };
    append(&encode(&db.state).unwrap());
    for v in db.state.reachable().into_iter().filter(|v| *v != 0) {
        append(&encode(&*db.images[&v]).unwrap());
    }
    for r in &db.state.receipts {
        append(&required(&db.store, &result_key(r.index)).unwrap());
    }
    let digest = Sha256::digest(&prior);
    prior.extend_from_slice(&digest);
    assert_eq!(
        db.export_snapshot_with_limit(prior.len()).unwrap().unwrap(),
        prior
    );
    assert!(db
        .export_snapshot_with_limit(prior.len() - 1)
        .unwrap()
        .is_none());
    assert!(db.export_snapshot_with_limit(16).unwrap().is_none());
    exec(&mut db, "old", "ROLLBACK");
    exec(&mut db, "", INC);
    assert!(db.export_snapshot_with_limit(SNAP_LIMIT).unwrap().is_some());
}
