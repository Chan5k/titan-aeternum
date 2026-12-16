//! Interrupt the real engine on real WAL, checkpoint and generation boundaries.
//! SIGKILL preserves kernel caches: no controller/power-loss claim.
use super::*;
use crate::{
    storage::{CheckpointBudget, Store},
    tx::Engine,
};

const TEST: &str = "storage::phase5_failpoints::metadata::v4_crash_matrix";
const WARM: &str = "UPDATE ledger SET n=n+1 WHERE id=1";
const MUTATE: &str = "UPDATE ledger SET n=n+7, label='after' WHERE id=1";

fn cmd(index: u64, query: &str) -> Value {
    json!({"type":"sql","sql":query,"params":[],"guarded_request":true,
           "request_id":format!("r1.{index}.{index:032x}")})
}

fn seed(dir: &Path, mode: &str) -> io::Result<()> {
    let mut db = Engine::open(dir.join("db"))?;
    db.apply(1, &json!({"type":"sql","sql":"CREATE TABLE ledger (id INTEGER PRIMARY KEY, label TEXT UNIQUE, n INTEGER)"}))?.unwrap();
    db.apply(
        2,
        &json!({"type":"sql","sql":"INSERT INTO ledger VALUES (1,'before',0)"}),
    )?
    .unwrap();
    db.migrate_incremental()?;
    if mode != "migrate" {
        db.migrate_metadata()?;
    }
    db.checkpoint()?;
    if mode == "generation" {
        db.enable_checkpoint_generations()?;
    }
    let warm = match mode {
        "eviction" | "generation" => 128,
        _ => 1,
    };
    for index in 3..3 + warm {
        let mut op = cmd(index, WARM);
        if index % 2 == 0 {
            op["guarded_request"] = json!(false);
            op["request_id"] = json!(format!("old-{index}"));
        }
        db.apply(index, &op)?.unwrap();
    }
    if mode == "install" {
        let mut source = Engine::open(dir.join("source"))?;
        source.install_snapshot(3, &db.export_snapshot()?)?;
        source.apply(4, &cmd(4, MUTATE))?.unwrap();
        fs::write(dir.join("incoming"), source.export_snapshot()?)?;
    }
    Ok(())
}

fn execute(db: &mut Engine, dir: &Path, mode: &str) -> io::Result<()> {
    let next = db.applied_index() + 1;
    match mode {
        "migrate" => db.migrate_metadata()?,
        "install" => db.install_snapshot(next, &fs::read(dir.join("incoming"))?)?,
        _ => {
            let reply = db.apply(next, &cmd(next, MUTATE))?.unwrap();
            assert_eq!(reply["affected"], 1);
            let p = &db.stats()["last_local_apply"];
            assert_eq!(p["incremental"], true);
            assert!(p["incremental_payload_bytes"].as_u64().unwrap() > 0);
        }
    }
    Ok(())
}

fn child(mode: &str) -> io::Result<()> {
    wait_for_parent();
    let mut db = Engine::open("db")?;
    ARMED.set(true);
    let capture = if mode == "generation" {
        Some(db.begin_checkpoint_generation(CheckpointBudget::default())?)
    } else {
        None
    };
    at("commit.invoke");
    execute(&mut db, Path::new("."), mode)?;
    step("commit.returned", Some(db.applied_index()));
    step("commit.ack", Some(db.applied_index()));
    if let Some(capture) = capture {
        let result = db.publish_checkpoint_generation(capture.build()?)?;
        assert_eq!(result.retained_suffix_frames, 1);
        at("generation.done");
    }
    panic!("worker escaped its boundary")
}

fn observe(dir: &Path) -> io::Result<Value> {
    let path = dir.join("db");
    let db = Engine::open(&path)?;
    let snapshot = db.export_snapshot()?;
    let logical = format!("{:x}", Sha256::digest(&snapshot));
    let index = db.applied_index();
    let v4 = db.stats()["incremental_metadata"].clone();
    drop(db);
    let raw = Store::open(&path)?;
    let physical = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&raw.prefix(b"tx/")?)?)
    );
    Ok(
        json!({"index":index,"v4":v4,"sequence":raw.stats().sequence,"logical":logical,"physical":physical}),
    )
}

fn verify_retry(dir: &Path, mode: &str, after: &Value) -> io::Result<()> {
    let path = dir.join("db");
    let mut db = Engine::open(&path)?;
    let i = after["index"].as_u64().unwrap();
    let r = cmd(i, if mode == "migrate" { WARM } else { MUTATE });
    let prior = db.apply(i, &r)?.unwrap();
    assert_eq!(prior["affected"], 1);
    let rows = |db: &Engine| {
        db.read_committed(&json!({"type":"sql","sql":"SELECT label,n FROM ledger WHERE id=1"}))
            .unwrap()["rows"]
            .clone()
    };
    let expected = match mode {
        "migrate" => json!([["before", 1]]),
        "eviction" | "generation" => json!([["after", 135]]),
        _ => json!([["after", 8]]),
    };
    assert_eq!(rows(&db), expected);
    assert_eq!(db.apply(i + 1, &r)?.unwrap(), prior);
    if matches!(mode, "eviction" | "generation") {
        assert!(db
            .apply(i + 2, &cmd(3, WARM))?
            .unwrap_err()
            .starts_with("REQUEST_EXPIRED"));
    }
    drop(db);
    assert_eq!(rows(&Engine::open(path)?), expected);
    Ok(())
}

#[test]
fn v4_crash_matrix() -> io::Result<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        return child(&mode);
    }
    for mode in ["migrate", "insert", "eviction", "install", "generation"] {
        let template = tempfile::tempdir()?;
        let root = template.path();
        seed(root, mode)?;
        let before = observe(root)?;
        execute(&mut Engine::open(root.join("db"))?, root, mode)?;
        let after = observe(root)?;
        assert_eq!(
            after["sequence"].as_u64().unwrap(),
            before["sequence"].as_u64().unwrap() + 1
        );
        assert_eq!(after["v4"], true);
        assert_eq!(before["v4"], mode != "migrate");
        assert_eq!(after["logical"] == before["logical"], mode == "migrate");
        let boundaries = if mode == "generation" {
            vec![
                "generation.rotate_before_selector",
                "generation.rotate_after_selector",
                "generation.build_started",
                "generation.build_complete",
                "generation.before_selector",
                "generation.after_selector",
                "generation.before_reclaim",
                "generation.after_reclaim",
                "generation.done",
            ]
        } else {
            BEFORE_APPEND.iter().chain(WRITE).copied().collect()
        };
        for site in boundaries {
            let attempt = tempfile::tempdir()?;
            let dir = attempt.path();
            seed(dir, mode)?;
            assert_eq!(observe(dir)?, before);
            let witness = dir.join("witness.jsonl");
            let mut log = File::create_new(&witness)?;
            interrupt_named(dir, &mut log, mode, site, TEST)?;
            let events = history(&witness)?;
            let ack = events.iter().any(|e| e["event"] == "commit.ack");
            let complete = !BEFORE_APPEND.contains(&site) && !site.starts_with("generation.rotate");
            assert_eq!(
                ack,
                site == "commit.ack" || (mode == "generation" && complete)
            );
            let expected = if complete { &after } else { &before };
            let first = observe(dir)?;
            assert_eq!(&first, expected, "{mode}: {site}");
            assert_eq!(&observe(dir)?, expected);
            if !complete {
                execute(&mut Engine::open(dir.join("db"))?, dir, mode)?;
                assert_eq!(observe(dir)?, after);
            }
            verify_retry(dir, mode, &after)?;
            println!(
                "META_CRASH:{}",
                json!({"operation":mode,"target":site,"complete":complete,
                "ack":ack,"before":before,"after":after,"cold":first,"trace":events})
            );
        }
    }
    Ok(())
}

#[test]
fn v4_fifo_advances_during_real_generation_build() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    seed(dir.path(), "generation")?;
    let path = dir.path().join("db");
    let mut db = Engine::open(&path)?;
    let cut = db.stats()["storage"]["sequence"].as_u64().unwrap();
    let mut control = Engine::open(dir.path().join("control"))?;
    control.install_snapshot(130, &db.export_snapshot()?)?;
    let capture = db.begin_checkpoint_generation(CheckpointBudget::default())?;
    let (hit, at_gate) = mpsc::channel();
    let (go, continue_build) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        checkpoint_generation::GATE.with(|gate| *gate.borrow_mut() = Some((hit, continue_build)));
        capture.build()
    });
    at_gate
        .recv_timeout(Duration::from_secs(15))
        .expect("no mid-build barrier");
    // Displace a guarded and a legacy receipt while the actual builder is
    // stopped after its first record. No scheduling/timing assumption.
    for index in 131..=132 {
        let op = cmd(index, if index == 131 { MUTATE } else { WARM });
        db.apply(index, &op)?.unwrap();
        control.apply(index, &op)?.unwrap();
        assert!(db.export_snapshot()? == control.export_snapshot()?);
    }
    go.send(()).unwrap();
    let result = db.publish_checkpoint_generation(worker.join().unwrap()?)?;
    assert_eq!(result.checkpoint_sequence, cut);
    assert_eq!(result.retained_suffix_frames, 2);
    drop(db);
    let mut db = Engine::open(path)?;
    assert!(db.export_snapshot()? == control.export_snapshot()?);
    for (index, op) in [(133, cmd(3, WARM)), (134, cmd(131, MUTATE))] {
        let result = db.apply(index, &op)?;
        if index == 133 {
            assert!(result.as_ref().unwrap_err().starts_with("REQUEST_EXPIRED"));
        } else {
            assert_eq!(result.as_ref().unwrap()["affected"], 1);
        }
        assert_eq!(result, control.apply(index, &op)?);
        assert!(db.export_snapshot()? == control.export_snapshot()?);
    }
    println!(
        "META_OVERLAP:{}",
        json!({"cut":cut,"suffix":result.retained_suffix_frames,
        "reopened":132,"final_index":134,"sha256":format!("{:x}",Sha256::digest(db.export_snapshot()?))})
    );
    Ok(())
}
