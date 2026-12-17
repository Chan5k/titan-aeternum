//! Compare complete canonical state against independent sequential replay,
//! including in-group SQL errors, guarded conflict, FIFO and prefix cleanup.
use serde_json::{json, Value};
use std::io;
use titan::tx::Engine;

fn guard(id: u64, sql: &str) -> Value {
    json!({"type":"sql", "params":[], "sql":sql,"guarded_request":true,"request_id":format!("r1.{}.{id:032x}",id+10)})
}

fn compare(
    mut engine: Engine,
    reference: &mut Engine,
    batch: &[Value],
    limit: usize,
) -> io::Result<Engine> {
    let first = reference.applied_index() + 1;
    let refs: Vec<_> = batch.iter().collect();
    let (after, results) = engine.apply_group(first, &refs, limit)?;
    engine = after;
    assert_eq!(results.len(), batch.len());
    for (i, cmd) in batch.iter().enumerate() {
        let expected = reference.apply(first + i as u64, cmd)?;
        match (&results[i], expected) {
            (Ok(actual), Ok(want)) => assert_eq!(actual["affected"], want["affected"]),
            (Err(actual), Err(want)) => assert_eq!(actual, &want),
            pair => panic!("outcome mismatch {pair:?}"),
        }
    }
    assert_eq!(engine.export_snapshot()?, reference.export_snapshot()?);
    Ok(engine)
}

#[test]
fn group_canonical_oracle_and_fifo_across_checkpoint() -> io::Result<()> {
    for limit in [1024, 1 << 20] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("candidate");
        let mut db = Engine::open(&path)?;
        db.enable_incremental();
        db.enable_checkpoint_generations()?;
        let mut reference = Engine::open(dir.path().join("sequential"))?;
        let insert = "INSERT INTO t VALUES (1,1,'alpha')";
        let change = "UPDATE t SET v=v+1, label='beta' WHERE id=1";
        let initial = [
            guard(
                1,
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, label TEXT UNIQUE)",
            ),
            guard(2, insert),
            guard(3, change),
            guard(3, change),
            guard(3, insert),
            guard(6, "INSERT INTO t VALUES (2,1,'beta')"),
            guard(7, "UPDATE t SET label='alpha' WHERE id=1"),
            guard(8, "UPDATE t SET v=v+2 WHERE id>=1 AND id<=1"), // reanchor
            guard(9, "INSERT INTO t VALUES (2,1,'beta')"),
            guard(10, "DELETE FROM t WHERE id=2"),
        ];
        db = compare(db, &mut reference, &initial, limit)?;
        let capture = db.begin_checkpoint_generation(Default::default())?;
        let mut full = (11..=136)
            .map(|i| guard(i, "UPDATE t SET v=v+1 WHERE id=1"))
            .collect::<Vec<_>>();
        full.push(guard(3, change)); // evicted AND expired: cannot execute
        full.push(guard(136, "UPDATE t SET v=v+1 WHERE id=1")); // retained
        db = compare(db, &mut reference, &full, limit)?;
        let prepared = capture.build()?;
        db.publish_checkpoint_generation(prepared)?;
        drop(db);
        let db = Engine::open(&path)?;
        assert_eq!(db.export_snapshot()?, reference.export_snapshot()?);
        assert_eq!(
            db.read_committed(&json!({"sql":"SELECT id,v,label FROM t ORDER BY id"}))
                .unwrap()["rows"],
            json!([[1, 130, "alpha"]])
        );
        assert_eq!(db.stats()["deduplicated"], 3);
    }
    Ok(())
}

#[test]
fn group_rejects_noncontiguous_unguarded_and_oversized_input() -> io::Result<()> {
    let private = tempfile::tempdir()?;
    let guarded = guard(1, "DELETE FROM t WHERE id=1");
    let plain = json!({"type":"sql","sql":"DELETE FROM t WHERE id=1"});
    for (first, batch) in [
        (2, vec![&guarded; 2]),
        (1, vec![&guarded, &plain]),
        (1, vec![&guarded; 129]),
    ] {
        let db = Engine::open(private.path())?;
        assert!(db.apply_group(first, &batch, 1024).is_err());
        assert_eq!(Engine::open(private.path())?.applied_index(), 0);
    }
    Ok(())
}
