//! Cut the actual grouped Engine before, inside and after physical barriers.
//! The parent records events, kills, checks independent SQL state, replays a
//! committed suffix, checks canonical snapshots and retries both identities.
use super::*;
use crate::tx::Engine;
const NAME: &str = "storage::phase5_failpoints::group::group_crash_matrix";

fn commands() -> [Value; 2] {
    [1, 2].map(|i| {
        json!({"type":"sql","sql":"UPDATE t SET v=v+? WHERE id=1","params":[i],
        "guarded_request":true,"request_id":format!("r1.12.{i:032x}")})
    })
}

fn seed() -> io::Result<Engine> {
    let mut engine = Engine::open("db")?;
    engine.enable_incremental();
    for (n, stmt) in [
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1,0)",
    ]
    .iter()
    .enumerate()
    {
        engine
            .apply(n as u64 + 1, &json!({"type":"sql","sql":stmt} ))?
            .unwrap();
    }
    Ok(engine)
}

fn child(mode: &str) -> io::Result<()> {
    wait_for_parent();
    let engine = seed()?;
    let commands = commands();
    ARMED.set(true);
    at("commit.invoke");
    let (engine, results) = engine.apply_group(
        3,
        &commands.each_ref(),
        if mode == "split" { 4 } else { 1 << 20 },
    )?;
    assert!(results.iter().all(Result::is_ok));
    step("commit.returned", Some(engine.applied_index()));
    panic!("child not interrupted")
}

#[test]
fn group_crash_matrix() -> io::Result<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        return child(&mode);
    }
    for (target, applied) in [
        ("commit.invoke", 2),
        ("group.staged", 2),
        ("wal.before_append", 2),
        ("wal.header", 2),
        ("wal.payload", 2),
        ("wal.appended", 4),
        ("wal.synced", 4),
        ("fence.before_write", 4),
        ("fence.written", 4),
        ("fence.synced", 4),
        ("index.before_publish", 4),
        ("index.mutated", 4),
        ("index.published", 4),
        ("group.between_frames", 3),
        ("commit.returned", 4),
    ] {
        let root = tempfile::tempdir()?;
        let mut witness = File::create_new(root.path().join("witness"))?;
        interrupt_named(
            root.path(),
            &mut witness,
            if applied == 3 { "split" } else { "joint" },
            target,
            NAME,
        )?;
        let mut db = Engine::open(root.path().join("db"))?;
        let value = |db: &Engine| {
            db.read_committed(&json!({"type":"sql","sql":"SELECT v FROM t WHERE id=1"}))
                .unwrap()["rows"]
                .clone()
        };
        assert_eq!(db.applied_index(), applied, "{target}");
        assert_eq!(
            value(&db),
            json!([[match applied {
                2 => 0,
                3 => 1,
                _ => 3,
            }]]),
            "{target}"
        );
        let mut reference = Engine::open(root.path().join("oracle"))?;
        for (n, stmt) in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO t VALUES (1,0)",
        ]
        .iter()
        .enumerate()
        {
            reference
                .apply(n as u64 + 1, &json!({"type":"sql","sql":stmt}))?
                .unwrap();
        }
        for (idx, cmd) in (3..=4).zip(commands()) {
            reference.apply(idx, &cmd)?.unwrap();
            if idx > applied {
                db.apply(idx, &cmd)?.unwrap();
            }
        }
        assert_eq!(
            reference.export_snapshot()?,
            db.export_snapshot()?,
            "{target}"
        );
        for (idx, cmd) in (5..=6).zip(commands()) {
            db.apply(idx, &cmd)?.unwrap();
            assert_eq!(value(&db), json!([[3]]));
        }
        eprintln!(
            "group cut: {target}; durable index observed: {applied}; recovered and retried: 3"
        );
    }
    Ok(())
}
