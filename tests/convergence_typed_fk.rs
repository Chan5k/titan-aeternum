use serde_json::json;
use titan::sql::{run,Database};

#[cfg(feature="convergence-typed-sql-lab")]
mod convergence_typed_fk_support;
#[cfg(feature="convergence-typed-sql-lab")]
use convergence_typed_fk_support::*;

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn typed_uuid_cascade_full_image_atomic_restore_and_index() {
    let dir=tempfile::tempdir().unwrap();
    let got=run_schedule(&dir.path().join("engine"));
    assert_eq!(got["after_commit"],got["after_reopen"]);
    assert_eq!(got["after_reopen"]["child"][0][4],json!(AMT));
    assert_eq!(got["committed_affected"],2);
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn typed_catalog_preserves_exact_uuid_fk_and_rejects_cycles() {
    let mut db=Database::default();
    let exec=|d:&mut Database,q:&str,p:&[serde_json::Value]| run(d,q,p).unwrap_or_else(|e|panic!("{q}:{e}"));
    exec(&mut db,"CREATE TABLE r (id UUID PRIMARY KEY)",&[]);
    exec(&mut db,"CREATE TABLE c (id UUID PRIMARY KEY, peer UUID, owner UUID REFERENCES r(id) ON DELETE CASCADE, credit NUMERIC(38,12))",&[]);
    exec(&mut db,"CREATE TABLE d (id UUID PRIMARY KEY, owner UUID REFERENCES c(id) ON DELETE CASCADE)",&[]);
    let base=db.clone();
    for q in [
       "CREATE TABLE bad (id UUID PRIMARY KEY, owner TEXT REFERENCES r(id) ON DELETE CASCADE)",
       "CREATE TABLE bad (id UUID PRIMARY KEY, owner NUMERIC(38,12) REFERENCES r(id) ON DELETE CASCADE)",
       "CREATE TABLE bad (id UUID PRIMARY KEY, owner UUID REFERENCES r(id) ON DELETE SET NULL)",
       "CREATE TABLE bad (id UUID PRIMARY KEY, owner UUID REFERENCES r(id) ON DELETE CASCADE DEFERRABLE)",
       "CREATE TABLE bad (id UUID PRIMARY KEY, owner UUID, FOREIGN KEY (id,owner) REFERENCES r(id) ON DELETE CASCADE)",
       "ALTER TABLE c ADD COLUMN edge UUID REFERENCES d(id)",
    ] { assert!(run(&mut db,q,&[]).is_err(),"{q}"); assert_eq!(db,base); }
    exec(&mut db,"INSERT INTO r VALUES ($1)",&[json!(A_ALT)]);
    assert!(run(&mut db,"INSERT INTO c VALUES ($1,NULL,$2,DECIMAL('1'))",&[json!(U1),json!(B)]).is_err());
    exec(&mut db,"INSERT INTO c VALUES ($1,NULL,$2,DECIMAL($3))",&[json!(U1),json!(A),json!(AMT)]);
    let shape=serde_json::to_value(&db).unwrap();
    let c=&shape["tables"]["c"];
    assert_eq!(c["cols"][2]["reference"],json!({"cascade":["r","id"]}));
    let row=&c["rows"]["u00000000000000000000000000000001"];
    assert_eq!(row[2],json!({"$uuid":"0123456789abcdef0123456789abcdef"}));
    assert_eq!(row[3],json!({"$numeric_38_12":"99999999999999999999999999999999999999"}));
    db.check().unwrap();
    let mut cycle=shape;
    cycle["tables"]["c"]["cols"][1]["reference"]=json!(["d","id"]);
    let decoded:Database=serde_json::from_value(cycle).unwrap();
    assert!(decoded.check().unwrap_err().contains("cycle contains ON DELETE CASCADE"));
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn integer_back_edge_policy_and_uuid_cascade_budget_remain_fail_closed() {
    let mut db=Database::default();
    let exec=|d:&mut Database,q:&str,p:&[serde_json::Value]| run(d,q,p).unwrap_or_else(|e|panic!("{q}: {e}"));
    exec(&mut db,"CREATE TABLE trunk (id BIGINT PRIMARY KEY)",&[]);
    exec(&mut db,"CREATE TABLE branch (id BIGINT PRIMARY KEY, parent BIGINT REFERENCES trunk(id) ON DELETE CASCADE)",&[]);
    let before=db.clone();
    let failure=run(&mut db,"ALTER TABLE trunk ADD COLUMN back BIGINT REFERENCES branch(id)",&[]).unwrap_err();
    assert!(failure.contains("cycle contains ON DELETE CASCADE"));
    assert_eq!(before,db);

    exec(&mut db,"CREATE TABLE p (id UUID PRIMARY KEY)",&[]);
    exec(&mut db,"CREATE TABLE c (id UUID PRIMARY KEY, parent UUID REFERENCES p(id) ON DELETE CASCADE, credit NUMERIC(38,12))",&[]);
    exec(&mut db,"INSERT INTO p VALUES ($1)",&[json!(A)]);
    for page in 0..82 {
        let rows=(0..100).map(|i|format!("('{:032x}','{A}',DECIMAL('3'))",page*100+i)).collect::<Vec<_>>().join(",");
        exec(&mut db,&format!("INSERT INTO c VALUES {rows}"),&[]);
    }
    let before=db.clone();
    assert!(run(&mut db,"DELETE FROM p WHERE id=$1",&[json!(A_ALT)]).unwrap_err().contains("row budget"));
    assert_eq!(before,db);
    db.check().unwrap();
}

#[test]
fn combined_lab_store_marker_boundary_and_legacy_fk() {
    use titan::{storage::Store,tx::Engine};
    let d=tempfile::tempdir().unwrap();
    let prefix=d.path().join("ordinary");
    std::fs::create_dir(&prefix).unwrap();
    let mut db=Database::default();
    run(&mut db,"CREATE TABLE p (id BIGINT PRIMARY KEY)",&[]).unwrap();
    run(&mut db,"CREATE TABLE regular (id BIGINT REFERENCES p(id))",&[]).unwrap();
    let legacy=serde_json::to_value(&db).unwrap();
    assert_eq!(legacy["tables"]["regular"]["cols"][0]["reference"],json!(["p","id"]));
    #[cfg(feature="convergence-typed-sql-lab")]
    {
        assert!(Engine::open(&prefix).is_err());
        assert!(Store::open(&prefix).is_err());
        assert!(std::fs::read_dir(&prefix).unwrap().next().is_none());
    }
    #[cfg(not(feature="convergence-typed-sql-lab"))]
    {
        assert!(Engine::open(&prefix).is_ok());
        let marked=d.path().join("marked");
        let nested_node=d.path().join("node");
        let nested=nested_node.join("engine");
        let old=d.path().join("standalone-fk");
        for (root,name,payload) in [
            (&marked,".titan-offline-typed-lab-v1",b"TITAN-TYPED-OFFLINE-LAB-V1".as_slice()),
            (&nested,".titan-offline-typed-lab-v1",b"TITAN-TYPED-OFFLINE-LAB-V1".as_slice()),
            (&old,".titan-offline-fk-lab-v1",b"TITAN-FK-LAB-V1".as_slice()),
        ] {
            std::fs::create_dir_all(root).unwrap();
            std::fs::write(root.join(name),payload).unwrap();
            assert!(Engine::open(root).err().unwrap().to_string().contains("marked offline typed SQL lab"));
            assert!(Store::open(root).is_err());
        }
        for root in [&marked,&nested_node,&old] {
            for command in [vec!["--id","1","--peers","1=127.0.0.1:9411","--data",root.to_str().unwrap()],
                            vec!["migrate-incremental","--data",root.to_str().unwrap()]] {
                let got=std::process::Command::new(env!("CARGO_BIN_EXE_titan"))
                    .args(command).env_remove("TITAN_TOKEN").output().unwrap();
                assert!(String::from_utf8_lossy(&got.stderr).contains("marked offline typed SQL lab"));
            }
        }
        for root in [&marked,&nested,&nested_node,&old] {
            assert_eq!(std::fs::read_dir(root).unwrap().count(),1);
        }
        assert!(run(&mut db,"CREATE TABLE no (id BIGINT REFERENCES p(id) ON DELETE CASCADE)",&[]).is_err());
        let mut shape=legacy;
        shape["tables"]["regular"]["cols"][0]["reference"]=json!({"cascade":["p","id"]});
        assert!(serde_json::from_value::<Database>(shape).is_err());
    }
}
