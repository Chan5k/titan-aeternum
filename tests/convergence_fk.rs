#[cfg(feature = "convergence-fk-lab")]
use serde_json::Value as V;
use serde_json::json;
use titan::sql::{run, Database};

#[test]
fn legacy_reference_serde_shape_and_default_qualification() {
    let mut db=Database::default();
    run(&mut db,"CREATE TABLE p (id BIGINT PRIMARY KEY)",&[]).unwrap();
    run(&mut db,"CREATE TABLE c (id BIGINT PRIMARY KEY, p BIGINT REFERENCES p(id))",&[]).unwrap();
    let serialized=serde_json::to_value(&db).unwrap();
    let reference=&serialized["tables"]["c"]["cols"][1]["reference"];
    assert_eq!(reference,&json!(["p","id"]));
    let restored:Database=serde_json::from_value(serialized.clone()).unwrap();
    assert_eq!(restored,db);
    db.check().unwrap();
    let mut cascade_shape=serialized;
    cascade_shape["tables"]["c"]["cols"][1]["reference"]=json!({"cascade":["p","id"]});
    #[cfg(not(feature="convergence-fk-lab"))]
    {
        assert!(serde_json::from_value::<Database>(cascade_shape).is_err());
        let err=run(&mut db,"CREATE TABLE q (id BIGINT REFERENCES p(id) ON DELETE CASCADE)",&[]).unwrap_err();
        assert!(!err.is_empty());
    }
    #[cfg(feature="convergence-fk-lab")]
    {
        let lab:Database=serde_json::from_value(cascade_shape.clone()).unwrap();
        assert_eq!(serde_json::to_value(&lab).unwrap(),cascade_shape);
        lab.check().unwrap();
    }
}

#[cfg(not(feature = "convergence-fk-lab"))]
#[test]
fn ordinary_engine_store_and_cli_refuse_empty_marked_roots_before_writing() {
    use titan::{storage::Store, tx::Engine};

    let tmp = tempfile::tempdir().unwrap();
    let direct = tmp.path().join("direct");
    let wrapped = tmp.path().join("node");
    let nested = wrapped.join("engine");
    let marker = ".titan-offline-fk-lab-v1";
    let payload = b"TITAN-FK-LAB-V1";
    for root in [&direct, &nested] {
        std::fs::create_dir_all(root).unwrap();
        std::fs::write(root.join(marker), payload).unwrap();
        for error in [
            Engine::open(root).err().unwrap(),
            Store::open(root).err().unwrap(),
            Store::open_with_cache(root, 1).err().unwrap(),
        ] {
            assert!(error.to_string().contains("marked offline FK lab"));
        }
    }

    // No real credentials, process startup, or sockets are needed. A
    // missing preflight would error on credentials before any serving path.
    for root in [&direct, &wrapped] {
        let path = root.to_str().unwrap();
        for args in [
            vec!["--id", "1", "--peers", "1=127.0.0.1:44444", "--data", path],
            vec!["migrate-incremental", "--data", path],
            vec!["migrate-metadata", "--data", path],
        ] {
            let got = std::process::Command::new(env!("CARGO_BIN_EXE_titan"))
                .args(args).env_remove("TITAN_TOKEN").output().unwrap();
            assert!(!got.status.success());
            assert!(String::from_utf8_lossy(&got.stderr).contains("marked offline FK lab"));
        }
    }
    for root in [&direct, &nested] {
        let files = std::fs::read_dir(root).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_name(), marker);
        assert_eq!(std::fs::read(root.join(marker)).unwrap(), payload);
    }
    assert_eq!(std::fs::read_dir(&wrapped).unwrap().count(), 1);
}

#[test]
fn ordinary_reference_cycles_are_unchanged() {
    let mut db = Database::default();
    for sql in [
        "CREATE TABLE a (id BIGINT PRIMARY KEY)",
        "CREATE TABLE b (id BIGINT PRIMARY KEY, peer BIGINT REFERENCES a(id))",
        "ALTER TABLE a ADD COLUMN peer BIGINT REFERENCES b(id)",
    ] {
        run(&mut db, sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    #[cfg(feature = "convergence-fk-lab")]
    {
        // This is a one-way cascade to the ordinary SCC, not a component
        // that actually contains a cascade edge.
        execute(&mut db, "CREATE TABLE leaf (id BIGINT PRIMARY KEY, a BIGINT REFERENCES a(id) ON DELETE CASCADE)");
    }
    db.check().unwrap();
}

#[cfg(feature = "convergence-fk-lab")]
#[test]
fn ordinary_alter_back_edge_cannot_close_a_cascade_dependency() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("engine");
    let mut lab = convergence_fk_support::Lab::create(&path);
    lab.fixture();
    let before = lab.snapshot();
    let error = lab.exec("ALTER TABLE p ADD COLUMN descendant BIGINT REFERENCES g(id)", None).unwrap_err();
    assert!(error.contains("cycle contains ON DELETE CASCADE"), "{error}");
    assert!(lab.exec("SELECT descendant FROM p", None).is_err());
    assert_eq!(lab.snapshot(), before);
    drop(lab);
    let mut reopened = convergence_fk_support::Lab::reopen(&path);
    assert_eq!(reopened.snapshot(), before);
    assert!(reopened.exec("SELECT descendant FROM p", None).is_err());
}

#[cfg(feature = "convergence-fk-lab")]
#[test]
fn decoded_catalog_refuses_a_cycle_entirely_below_a_root() {
    let mut db = Database::default();
    execute(&mut db, "CREATE TABLE root (id BIGINT PRIMARY KEY)");
    execute(&mut db, "CREATE TABLE upper (id BIGINT PRIMARY KEY, next BIGINT, root BIGINT REFERENCES root(id) ON DELETE CASCADE)");
    execute(&mut db, "CREATE TABLE lower (id BIGINT PRIMARY KEY, upper BIGINT REFERENCES upper(id) ON DELETE CASCADE)");
    // The true DAG is accepted and survives the same typed decoder used by
    // native durable images; a second synthetic declaration closes a cycle
    // between descendants. The unrelated root has no return edge.
    let mut shape = serde_json::to_value(&db).unwrap();
    let good: Database = serde_json::from_slice(&serde_json::to_vec(&shape).unwrap()).unwrap();
    good.check().unwrap();
    shape["tables"]["upper"]["cols"][1]["reference"] = json!({"cascade":["lower","id"]});
    let bad: Database = serde_json::from_slice(&serde_json::to_vec(&shape).unwrap()).unwrap();
    let saved = serde_json::to_value(&bad).unwrap();
    let error = bad.check().unwrap_err();
    assert!(error.contains("cycle contains ON DELETE CASCADE"), "{error}");
    assert_eq!(serde_json::to_value(&bad).unwrap(), saved);
}

#[cfg(feature="convergence-fk-lab")]
mod convergence_fk_support;
#[cfg(feature="convergence-fk-lab")]
use titan::tx::Engine;

#[cfg(feature="convergence-fk-lab")]
#[test]
fn exact_native_savepoint_rollback_cascade_and_cold_reopen() {
    let tmp=tempfile::tempdir().unwrap();
    let result=convergence_fk_support::run_schedule(&tmp.path().join("fk-engine"));
    assert_eq!(result["after_commit"],result["after_reopen"]);
    assert_eq!(result["before"],result["after_reject"]);
}

#[cfg(feature="convergence-fk-lab")]
#[test]
fn lab_binary_fails_closed_and_engine_refuses_unmarked_store() {
    let tmp=tempfile::tempdir().unwrap();
    let existing=tmp.path().join("ordinary");
    std::fs::create_dir(&existing).unwrap();
    assert!(Engine::open(&existing).is_err());
    assert!(titan::storage::Store::open(&existing).is_err());
    assert!(Engine::create_fk_lab(&existing).is_err());
    assert!(std::fs::read_dir(&existing).unwrap().next().is_none());
    let marker_dir=tmp.path().join("marked");
    let mut engine=Engine::create_fk_lab(&marker_dir).unwrap();
    assert!(engine.migrate_incremental().is_err());
    assert!(engine.migrate_metadata().is_err());
    assert!(engine.enable_incremental().is_err());
    drop(engine);
    let unsafe_cli_path=tmp.path().join("no-cli-store");
    let binary=env!("CARGO_BIN_EXE_titan");
    for options in [vec!["--help"],vec!["--id","1","--peers","1=127.0.0.1:44444","--data",unsafe_cli_path.to_str().unwrap()],
                    vec!["migrate-incremental","--data",unsafe_cli_path.to_str().unwrap()]] {
        let out=std::process::Command::new(binary).args(options).output().unwrap();
        assert_eq!(out.status.code(),Some(78));
        assert!(String::from_utf8_lossy(&out.stderr).contains("offline-only"));
    }
    assert!(!unsafe_cli_path.exists());
}

#[cfg(feature="convergence-fk-lab")]
#[test]
fn rejected_statement_marks_the_explicit_transaction_and_savepoint_restores_it() {
    let tmp=tempfile::tempdir().unwrap();
    let path=tmp.path().join("fk-engine");
    let mut lab=convergence_fk_support::Lab::create(&path);
    lab.fixture();
    let before=lab.snapshot();
    let id=Some("failed_demo");
    lab.ok("BEGIN",id);
    lab.ok("SAVEPOINT before_delete",id);
    let error=lab.exec("DELETE FROM p WHERE id<=2",id).expect_err("retained FK blocks both roots");
    assert!(error.contains("foreign key from keep.grand"));
    let error=lab.exec("SELECT id FROM c ORDER BY id",id).expect_err("transaction is failed");
    assert!(error.starts_with("25P02"));
    assert_eq!(lab.snapshot(),before);
    lab.ok("ROLLBACK TO before_delete",id);
    assert_eq!(lab.ok("SELECT id FROM c ORDER BY id",id)["rows"],json!([[10],[11],[12],[13]]));
    lab.ok("COMMIT",id);
    drop(lab);
    assert_eq!(convergence_fk_support::Lab::reopen(&path).snapshot(),before);
}

#[cfg(feature="convergence-fk-lab")]
fn execute(db:&mut Database,sql:&str) -> V {
    run(db,sql,&[]).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[cfg(feature="convergence-fk-lab")]
#[test]
fn rejects_unsupported_ddl_and_unrelated_violations_without_change() {
    let mut db=Database::default();
    execute(&mut db,"CREATE TABLE p (id BIGINT PRIMARY KEY)");
    execute(&mut db,"CREATE TABLE q (id TEXT PRIMARY KEY)");
    for sql in [
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE SET NULL)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON UPDATE CASCADE)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE DEFERRABLE)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE, FOREIGN KEY (pid) REFERENCES p(id))",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) REFERENCES p(id) ON DELETE CASCADE)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (id,pid) REFERENCES p(id) ON DELETE CASCADE)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES qx(id) ON DELETE CASCADE)",
        "CREATE TABLE qx (id BIGINT PRIMARY KEY, pid TEXT REFERENCES q(id) ON DELETE CASCADE)",
        "ALTER TABLE q ADD COLUMN pid BIGINT REFERENCES p(id) ON DELETE CASCADE",
    ] {
        let before=db.clone();
        assert!(run(&mut db,sql,&[]).is_err(),"{sql}");
        assert_eq!(db,before);
    }
    execute(&mut db,"CREATE TABLE qx (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id) ON DELETE CASCADE)");
    let before=db.clone();
    assert!(run(&mut db,"INSERT INTO qx VALUES (1,9)",&[]).is_err());
    assert_eq!(db,before);
    assert_eq!(execute(&mut db,"DELETE FROM p WHERE id=9")["affected"],0);
    assert_eq!(db,before);
    db.check().unwrap();
}

#[cfg(feature="convergence-fk-lab")]
#[test]
fn bounded_plan_rejects_both_limits_before_any_write() {
    let mut db=Database::default();
    execute(&mut db,"CREATE TABLE p (id BIGINT PRIMARY KEY)");
    execute(&mut db,"INSERT INTO p VALUES (1)");
    execute(&mut db,"CREATE TABLE c (k BIGINT REFERENCES p(id) ON DELETE CASCADE)");
    for _ in 0..82 {
        let batch=std::iter::repeat_n("(1)",100).collect::<Vec<_>>().join(",");
        execute(&mut db,&format!("INSERT INTO c VALUES {batch}"));
    }
    let before=db.clone();
    let err=run(&mut db,"DELETE FROM p WHERE id=1",&[]).unwrap_err();
    assert!(err.contains("row budget"),"{err}");
    assert_eq!(db,before);
    assert_eq!(db.catalog()[1]["rows"],1);
    db.check().unwrap();

    execute(&mut db,"DROP TABLE c");
    execute(&mut db,"CREATE TABLE c (k BIGINT REFERENCES p(id) ON DELETE CASCADE)");
    execute(&mut db,"CREATE TABLE fan (a BIGINT REFERENCES p(id), b BIGINT REFERENCES p(id))");
    for _ in 0..165 {
        let batch=std::iter::repeat_n("(NULL,NULL)",100).collect::<Vec<_>>().join(",");
        execute(&mut db,&format!("INSERT INTO fan VALUES {batch}"));
    }
    let before=db.clone();
    let err=run(&mut db,"DELETE FROM p WHERE id=1",&[]).unwrap_err();
    assert!(err.contains("inspection budget"),"{err}");
    assert_eq!(db,before);
    db.check().unwrap();
}
