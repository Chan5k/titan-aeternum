//! SIGKILL the *real* SQL Engine at the store's test-only I/O barriers.
//! A separate parent checks the entire physical transaction namespace, SQL
//! values and indexes, guarded result and applied-index continuity. No clock-
//! based fault selection. These are process deaths, not power-loss tests.
use super::*;
use crate::{storage::Store, tx::Engine};

const TEST: &str = "storage::phase5_failpoints::incremental_sql::sql_crash_matrix";
const SELECT: &str = "SELECT id, balance, label FROM ledger ORDER BY id";
const MODIFY: &str = "UPDATE ledger SET balance=balance+7, label='gamma' WHERE id=1";
const INSERT: &str = "INSERT INTO ledger VALUES (3,300,'gamma')";
const DELETE: &str = "DELETE FROM ledger WHERE id=1";
const TOKEN: &str = "r1.4.00000000000000000000000000000001";

fn sql(stmt: &str) -> Value {
    json!({"type":"sql", "sql":stmt, "params":[]})
}

fn command(mode: &str) -> Value {
    let stmt = match mode {
        "insert" => INSERT,
        "delete" => DELETE,
        "update" | "install" | "migrate" | "activate" => MODIFY,
        "materialize" => "UPDATE ledger SET balance=balance+7, label='gamma' WHERE id>=1 AND id<=1",
        _ => panic!("unknown SQL test mode"),
    };
    json!({"type":"sql", "sql":stmt, "params":[], "request_id":TOKEN, "guarded_request":true})
}

fn seed(dir: &Path, mode: &str) -> io::Result<()> {
    let mut db = Engine::open(dir.join("db"))?;
    db.apply(1, &sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, label TEXT UNIQUE)"))?.unwrap();
    db.apply(2, &sql("INSERT INTO ledger VALUES (1,100,'alpha')"))?
        .unwrap();
    db.checkpoint()?;
    // The last pre-existing acknowledged row is WAL-only at this point.
    if mode == "materialize" {
        db.migrate_incremental()?;
    }
    db.apply(3, &sql("INSERT INTO ledger VALUES (2,200,'beta')"))?
        .unwrap();
    if mode == "activate" {
        assert_eq!(db.stats()["incremental_sql"], false);
    } else if mode == "migrate" {
        db.apply(4, &command(mode))?.unwrap();
        assert_eq!(db.stats()["incremental_sql"], false);
    } else {
        db.migrate_incremental()?;
        assert_eq!(db.stats()["incremental_sql"], true);
        if mode == "install" {
            let mut primary = Engine::open(dir.join("source"))?;
            primary.install_snapshot(3, &db.export_snapshot()?)?;
            primary.migrate_incremental()?;
            primary.apply(4, &command(mode))?.unwrap();
            assert_point(&primary);
            fs::write(dir.join("incoming"), primary.export_snapshot()?)?;
        }
    }
    Ok(())
}

fn assert_point(db: &Engine) {
    let stats = db.stats();
    let profile = &stats["last_local_apply"];
    assert_eq!(profile["incremental"], true, "{profile}");
    assert_eq!(profile["logical_image_bytes"], 0);
    assert!(profile["incremental_payload_bytes"].as_u64().unwrap() > 0);
    assert_eq!(stats["incremental_overlay"]["rows"], 1);
    assert!(stats["incremental_overlay"]["indexes"].as_u64().unwrap() > 0);
}

fn perform(db: &mut Engine, dir: &Path, mode: &str) -> io::Result<()> {
    if mode == "activate" {
        db.enable_incremental();
    }
    match mode {
        "install" => db.install_snapshot(4, &fs::read(dir.join("incoming"))?)?,
        "migrate" => {
            db.migrate_incremental()?;
        }
        _ => {
            let out = db.apply(4, &command(mode))?.unwrap();
            assert_eq!(out["affected"], 1);
            if mode == "materialize" {
                let profile = &db.stats()["last_local_apply"];
                assert_eq!(profile["incremental"], false);
                assert_eq!(profile["incremental_reanchored"], true);
                assert!(profile["logical_image_bytes"].as_u64().unwrap() > 0);
            } else {
                assert_point(db);
            }
        }
    }
    assert_eq!(db.applied_index(), 4);
    assert_eq!(db.stats()["incremental_sql"], true);
    Ok(())
}

fn child(mode: &str) -> io::Result<()> {
    wait_for_parent();
    if mode == "recovery" {
        ARMED.set(true);
        let db = Engine::open("db")?;
        step("open.returned", Some(db.applied_index()));
    } else {
        let mut db = Engine::open("db")?;
        ARMED.set(true);
        at("commit.invoke");
        perform(&mut db, Path::new("."), mode)?;
        step("commit.returned", Some(db.applied_index()));
        // Only the parent seeing this step counts as an observed ACK.
        step("commit.ack", Some(db.applied_index()));
        at("checkpoint.invoke");
        db.checkpoint()?;
        step("checkpoint.ack", Some(db.applied_index()));
    }
    panic!("worker was not stopped by parent")
}

fn observe_sql(db: &Engine, mode: &str, complete: bool) -> io::Result<Value> {
    let guarded = complete || mode == "migrate";
    let activated = complete || !matches!(mode, "activate" | "migrate");
    let index = if guarded { 4 } else { 3 };
    let rows = match (mode, guarded) {
        (_, false) => json!([[1, 100, "alpha"], [2, 200, "beta"]]),
        ("delete", true) => json!([[2, 200, "beta"]]),
        ("insert", true) => json!([[1, 100, "alpha"], [2, 200, "beta"], [3, 300, "gamma"]]),
        _ => json!([[1, 107, "gamma"], [2, 200, "beta"]]),
    };
    let stats = db.stats();
    assert_eq!(db.applied_index(), index);
    assert_eq!(stats["version"], index);
    assert_eq!(stats["incremental_sql"], activated);
    let observed = db.read_committed(&sql(SELECT)).unwrap()["rows"].clone();
    assert_eq!(observed, rows);
    for id in 1..=3 {
        let query = format!("SELECT id, balance, label FROM ledger WHERE id={id}");
        let expected = rows
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r[0] == id)
            .collect::<Vec<_>>();
        assert_eq!(
            db.read_committed(&sql(&query)).unwrap()["rows"],
            json!(expected)
        );
    }
    for name in ["alpha", "beta", "gamma"] {
        let query = format!("SELECT id, balance, label FROM ledger WHERE label='{name}'");
        let expected = rows
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r[2] == name)
            .collect::<Vec<_>>();
        assert_eq!(
            db.read_committed(&sql(&query)).unwrap()["rows"],
            json!(expected)
        );
    }
    let logical = db.export_snapshot()?;
    assert_eq!(
        &logical[..8],
        if guarded { b"TITNSM02" } else { b"TITNSM01" }
    );
    Ok(
        json!({"applied":db.applied_index(), "rows":observed, "incremental_sql":activated,
        "snapshot_sha256":format!("{:x}", Sha256::digest(logical))}),
    )
}

// Separate opens exercise both the actual cold-start SQL reconstruction and
// the underlying KV records. Comparing complete namespaces catches orphan
// keys, e.g. a surviving V1 marker or a second stale unique-index entry.
fn observed(dir: &Path, mode: &str, complete: bool) -> io::Result<Value> {
    let path = dir.join("db");
    let mut state = observe_sql(&Engine::open(&path)?, mode, complete)?;
    let raw = Store::open(path)?;
    assert_eq!(
        raw.try_get(b"tx/result/4")?.is_some(),
        complete || mode == "migrate"
    );
    let versions = raw.prefix(b"tx/state/")?;
    assert_eq!(versions.len(), 1);
    let version = match (mode, complete) {
        ("activate", false) => "tx/state/1",
        ("migrate", false) => "tx/state/2",
        _ => "tx/state/3",
    };
    assert_eq!(versions[0].0, version.as_bytes());
    state["format_key"] = json!(version);
    state["sequence"] = json!(raw.stats().sequence);
    state["namespace_sha256"] = json!(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&raw.prefix(b"tx/")?)?)
    ));
    Ok(state)
}

fn single_cut(
    mode: &str,
    target: &str,
    recovery: Option<&str>,
    before: &Value,
    after: &Value,
) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    seed(root, mode)?;
    assert_eq!(&observed(root, mode, false)?, before);
    let witness = root.join("witness.jsonl");
    let mut log = File::create_new(&witness)?;
    journal(&mut log, json!({"event":"preexisting.ack","state":before}))?;
    interrupt_named(root, &mut log, mode, target, TEST)?;
    if let Some(point) = recovery {
        interrupt_named(root, &mut log, "recovery", point, TEST)?;
    }
    let events = history(&witness)?;
    let ack = events.iter().any(|e| e["event"] == "commit.ack");
    assert_eq!(ack, target == "commit.ack" || CHECKPOINT.contains(&target));
    // For process-only SIGKILL the complete frame remains in the OS cache
    // even at wal.appended. Incomplete frames must never be applied.
    let complete = !BEFORE_APPEND.contains(&target);
    let expected = if complete { after } else { before };
    for _ in 0..2 {
        let state = observed(root, mode, complete)?;
        journal(&mut log, json!({"event":"cold_open","state":state}))?;
        assert_eq!(&state, expected, "{mode} {target} {recovery:?}");
    }
    let path = root.join("db");
    let mut db = Engine::open(&path)?;
    if !complete {
        perform(&mut db, root, mode)?;
    }
    // Same-index replay cannot silently mint another receipt; index 5 is
    // already past the deadline and can only succeed on a real cached hit.
    let cmd = command(mode);
    let prior = db.apply(4, &cmd)?.unwrap();
    assert_eq!(prior["affected"], 1);
    assert_eq!(prior, db.apply(5, &cmd)?.unwrap());
    let mut altered = cmd.clone();
    altered["sql"] = json!("UPDATE ledger SET balance=0 WHERE id=2");
    assert!(db.apply(6, &altered)?.unwrap_err().contains("reused"));
    drop(db);
    let db = Engine::open(path)?;
    assert_eq!(db.applied_index(), 6);
    assert_eq!(db.stats()["version"], 4);
    let final_rows = db.read_committed(&sql(SELECT)).unwrap()["rows"].clone();
    assert_eq!(final_rows, after["rows"]);
    println!(
        "\nINC_CRASH:{}",
        json!({"operation":mode,"target":target,"recovery":recovery,
        "ack_observed":ack,"complete_at_first_restart":complete,"events":history(&witness)?,
        "retry_affected":prior["affected"],"final_rows":final_rows,"final_index":db.applied_index()})
    );
    Ok(())
}

#[test]
fn sql_crash_matrix() -> io::Result<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        return child(&mode);
    }
    for mode in ["update", "insert", "delete", "install", "migrate", "activate", "materialize"] {
        let template = tempfile::tempdir()?;
        let root = template.path();
        seed(root, mode)?;
        let before = observed(root, mode, false)?;
        perform(&mut Engine::open(root.join("db"))?, root, mode)?;
        let after = observed(root, mode, true)?;
        assert_eq!(
            after["sequence"].as_u64(),
            before["sequence"].as_u64().map(|s| s + 1),
            "the operation must be one atomic Store publication"
        );
        for &target in BEFORE_APPEND.iter().chain(WRITE) {
            single_cut(mode, target, None, &before, &after)?;
        }
        if mode == "update" {
            for &target in CHECKPOINT {
                single_cut(mode, target, None, &before, &after)?;
            }
            for (write, recovery) in [
                ("wal.payload", "recover.before_trim"),
                ("wal.synced", "recover.refenced"),
                ("checkpoint.file_synced", "open.staging_removed"),
                ("checkpoint.published", "recover.trimmed"),
            ] {
                single_cut(mode, write, Some(recovery), &before, &after)?;
            }
        }
    }
    Ok(())
}
