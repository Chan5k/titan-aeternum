//! Public SQL, physical storage, and compile-time compatibility tests.
use serde_json::{json, Value as V};
use std::process::Command;
use tempfile::tempdir;
use titan::{sql::{run, Database}, tx::Engine};

const MAX:&str="99999999999999999999999999.999999999999";
const MIN:&str="-99999999999999999999999999.999999999999";
const BIG:&str="9007199254740993.000000000001";
const SCHEMA:&str="CREATE TABLE wallet (id BIGINT PRIMARY KEY, bal NUMERIC(38,12), memo TEXT)";
fn cmd(sql:&str,p:Vec<V>)->V { json!({"type":"sql","sql":sql,"params":p}) }

#[cfg(feature="convergence-typed-sql-lab")]
fn exec(db:&mut Database,s:&str,p:&[V])->V {run(db,s,p).unwrap_or_else(|e|panic!("{s}: {e}"))}
#[cfg(feature="convergence-typed-sql-lab")]
fn sample()->Database {
    let mut d=Database::default();
    exec(&mut d,SCHEMA,&[]);
    exec(&mut d,"INSERT INTO wallet VALUES (1,DECIMAL($1),'large'),(2,DECIMAL($2),'negative'),(3,NULL,'missing'),(4,DECIMAL($3),'max')",
        &[json!(BIG),json!(MIN),json!(MAX)]);
    d
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn exact_native_crud_sort_and_twelve_place_arithmetic() {
    let mut d=sample();
    assert_eq!(exec(&mut d,"SELECT id,bal FROM wallet ORDER BY bal",&[])["rows"],json!([[2,MIN],[1,BIG],[4,MAX],[3,null]]));
    assert_eq!(exec(&mut d,"SELECT bal,bal + DECIMAL($1) FROM wallet WHERE bal=DECIMAL($2)",
        &[json!("0.000000000001"),json!(BIG)])["rows"],json!([[BIG,"9007199254740993.000000000002"]]));
    assert_eq!(exec(&mut d,"SELECT id FROM wallet WHERE bal > DECIMAL('-1') AND bal < DECIMAL($1) ORDER BY id",&[json!(MAX)])["rows"],json!([[1]]));
    exec(&mut d,"UPDATE wallet SET bal = bal - DECIMAL('0.000000000002') WHERE id=1",&[]);
    assert_eq!(exec(&mut d,"SELECT bal FROM wallet WHERE id=1",&[])["rows"],json!([["9007199254740992.999999999999"]]));
    assert_eq!(exec(&mut d,"SELECT bal + DECIMAL('1'), DECIMAL('1') - bal FROM wallet WHERE id=3 AND bal IS NULL",&[])["rows"],json!([[null,null]]));
    assert_eq!(exec(&mut d,"SELECT id FROM wallet WHERE bal=NULL",&[])["rows"],json!([]));
    // NULL results never coerce numbers or objects; negative zero is canonical.
    exec(&mut d,"INSERT INTO wallet VALUES (5,DECIMAL('-000.00'),'zero')",&[]);
    assert_eq!(exec(&mut d,"SELECT bal FROM wallet WHERE id=5",&[])["rows"],json!([["0.000000000000"]]));
    exec(&mut d,"DELETE FROM wallet WHERE bal=DECIMAL($1)",&[json!(MIN)]);
    assert_eq!(exec(&mut d,"SELECT COUNT(*) FROM wallet",&[])["rows"],json!([[4]]));
    d.check().unwrap();
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn overflow_and_mixed_types_never_partially_mutate() {
    let mut d=sample();
    let before=serde_json::to_vec(&d).unwrap();
    for q in [
        "UPDATE wallet SET bal=bal+DECIMAL('0.000000000001')",
        "UPDATE wallet SET bal=bal-DECIMAL('0.000000000001') WHERE id=2",
        "SELECT bal+DECIMAL('0.000000000001') FROM wallet WHERE id=4",
        "UPDATE wallet SET bal=bal*DECIMAL('0.1') WHERE id=1",
        "UPDATE wallet SET bal=bal/DECIMAL('2') WHERE id=1",
        "UPDATE wallet SET bal=bal+1 WHERE id=999",
        "UPDATE wallet SET bal=1.5 WHERE id=999",
        "UPDATE wallet SET memo=bal WHERE id=999",
        "UPDATE wallet SET bal=memo WHERE id=999",
        "SELECT bal FROM wallet WHERE bal='9007199254740993.000000000001' AND id=-1",
        "SELECT bal FROM wallet WHERE bal=id",
        "SELECT bal FROM wallet WHERE bal IN (DECIMAL('1'))",
        "SELECT sum(bal) FROM wallet",
        "SELECT DISTINCT bal FROM wallet",
        "SELECT a.bal FROM wallet a JOIN wallet b ON a.id=b.id",
        "SELECT bal FROM (SELECT bal FROM wallet) s",
        "SELECT DECIMAL('1')",
        "SELECT bal+NULL FROM wallet GROUP BY bal",
        "ALTER TABLE wallet ADD z TEXT",
    ] {
        assert!(run(&mut d,q,&[]).is_err(),"{q}");
        assert_eq!(serde_json::to_vec(&d).unwrap(),before,"{q}");
    }
    d.check().unwrap();
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn malformed_inputs_and_unsupported_schema_reject_before_scan() {
    let mut d=Database::default();
    exec(&mut d,SCHEMA,&[]);
    for raw in [json!("1e2"),json!("NaN"),json!("Infinity"),json!("1.0000000000000"),
        json!("0.1234567890129"),json!("100000000000000000000000000"),json!(" 10"),json!(2),json!(0.02),
        json!(9007199254740993_i64),json!(null),json!({"$numeric_38_12":"1"}),json!(true)] {
        for q in ["SELECT id FROM wallet WHERE bal=DECIMAL($1)","INSERT INTO wallet VALUES (1,DECIMAL($1),'n')",
            "UPDATE wallet SET bal=DECIMAL($1) WHERE id=-100"] {
            assert!(run(&mut d,q,std::slice::from_ref(&raw)).is_err(),"{q}: {raw}");
        }
    }
    for q in [
        "CREATE TABLE t (bal NUMERIC(37,12))","CREATE TABLE t (bal NUMERIC(38,11))",
        "CREATE TABLE t (bal DECIMAL(38,12))","CREATE TABLE t (bal NUMERIC(38,12) PRIMARY KEY)",
        "CREATE TABLE t (bal NUMERIC(38,12) UNIQUE)","CREATE TABLE t (bal NUMERIC(38,12) REFERENCES wallet(id))",
        "CREATE TABLE t (bal NUMERIC(38,12) DEFAULT NULL)",
        "CREATE TABLE t (bal NUMERIC(38,12) DEFAULT DECIMAL('0'))",
        "ALTER TABLE wallet ADD z NUMERIC(38,12)",
    ] { assert!(run(&mut d,q,&[]).is_err(),"{q}"); }
    exec(&mut d,"CREATE TABLE not_nullable (id BIGINT PRIMARY KEY, bal NUMERIC(38,12) NOT NULL)",&[]);
    assert!(run(&mut d,"INSERT INTO not_nullable VALUES (1,NULL)",&[]).is_err());
    assert!(run(&mut d,"INSERT INTO not_nullable(id) VALUES (2)",&[]).is_err());
}

#[test]
fn untouched_legacy_kind_and_old_table_serialization() {
    let mut d=Database::default();
    run(&mut d,"CREATE TABLE baseline (id BIGINT PRIMARY KEY, a NUMERIC DEFAULT 1.25, b DECIMAL DEFAULT 2.50)",&[]).unwrap();
    run(&mut d,"INSERT INTO baseline(id) VALUES (1)",&[]).unwrap();
    let saved=serde_json::to_value(&d).unwrap();
    assert_eq!(saved["tables"]["baseline"]["cols"][1]["kind"],"Real");
    assert_eq!(saved["tables"]["baseline"]["cols"][2]["kind"],"Real");
    assert_eq!(saved["tables"]["baseline"]["rows"]["i8000000000000001"],json!([1,1.25,2.5]));
    let mut db:Database=serde_json::from_value(saved.clone()).unwrap();
    db.check().unwrap();
    assert_eq!(serde_json::to_value(&db).unwrap(),saved);
    #[cfg(feature="convergence-typed-sql-lab")]
    {
        exec(&mut db,SCHEMA,&[]);
        exec(&mut db,"INSERT INTO wallet VALUES (1,DECIMAL($1),'x')",&[json!(BIG)]);
        let mut current=serde_json::to_value(&db).unwrap();
        assert_eq!(current["tables"]["baseline"],saved["tables"]["baseline"]);
        let row=&mut current["tables"]["wallet"]["rows"]["i8000000000000001"];
        assert_eq!(row[1],json!({"$numeric_38_12":"9007199254740993000000000001"}));
        for malformed in [json!(9007199254740992.0),json!(BIG),json!({"$numeric_38_12":"-0"}),json!({"$numeric_38_12":"+1"}),json!({"$numeric_38_12":"100000000000000000000000000000000000000"})]{
            let mut r=current.clone();
            r["tables"]["wallet"]["rows"]["i8000000000000001"][1]=malformed;
            let bad:Database=serde_json::from_value(r).unwrap();
            assert!(bad.check().is_err());
        }
    }
    #[cfg(not(feature="convergence-typed-sql-lab"))]
    {
        assert!(run(&mut db,SCHEMA,&[]).unwrap_err().contains("type parameters unsupported"));
        assert!(run(&mut db,"SELECT DECIMAL('1')",&[]).unwrap_err().contains("unknown function decimal"));
        assert_eq!(serde_json::to_value(&db).unwrap(),saved);
    }
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn physical_store_fallback_wal_reopen_checkpoint_and_snapshot() {
    let dir=tempdir().unwrap();
    let path=dir.path().join("engine");
    let mut e=Engine::create_typed_lab(&path).unwrap();
    e.apply(1,&cmd(SCHEMA,vec![])).unwrap().unwrap();
    e.migrate_incremental().unwrap();
    assert_eq!(e.stats()["incremental_sql"],true);
    e.apply(2,&cmd("INSERT INTO wallet VALUES (1,DECIMAL($1),'big'),(2,DECIMAL($2),'max')",vec![json!(BIG),json!(MAX)])).unwrap().unwrap();
    e.apply(3,&cmd("UPDATE wallet SET bal=bal-DECIMAL('0.000000000001') WHERE id=1",vec![])).unwrap().unwrap();
    let p=&e.stats()["last_local_apply"];
    assert_eq!(p["incremental"],false); assert_eq!(p["incremental_payload_bytes"],0);
    assert!(p["logical_image_bytes"].as_u64().unwrap()>0);
    let status=e.stats();
    let read=cmd("SELECT id,bal FROM wallet ORDER BY id",vec![]);
    let accepted=e.read_committed(&read).unwrap()["rows"].clone();
    assert_eq!(accepted,json!([[1,"9007199254740993.000000000000"],[2,MAX]]));
    let failure=e.apply(4,&cmd("UPDATE wallet SET bal=bal+DECIMAL('0.000000000001')",vec![])).unwrap();
    assert!(failure.unwrap_err().contains("finite NUMERIC(38,12) lab range"));
    assert_eq!(e.applied_index(),4); // logical failure consumes its committed command index
    for field in ["data_sha256","catalog","version"] { assert_eq!(e.stats()[field],status[field],"{field}"); }
    assert_eq!(e.read_committed(&read).unwrap()["rows"],accepted);
    let snap=e.export_snapshot().unwrap(); drop(e);
    let mut e=Engine::open(&path).unwrap(); assert_eq!(e.export_snapshot().unwrap(),snap);
    e.checkpoint().unwrap(); drop(e);
    let e=Engine::open(&path).unwrap(); assert_eq!(e.export_snapshot().unwrap(),snap);
    let fresh=dir.path().join("fresh");
    let mut dest=Engine::create_typed_lab(&fresh).unwrap();
    dest.install_snapshot(4,&snap).unwrap(); drop(dest);
    let dest=Engine::open(&fresh).unwrap();
    assert_eq!(dest.export_snapshot().unwrap(),snap);
    assert_eq!(dest.read_committed(&read).unwrap()["rows"],accepted);
}

#[test]
fn server_binary_cannot_serve_lab_data() {
    let dir=tempdir().unwrap();
    let absent=dir.path().join("absent");
    let p=absent.to_str().unwrap();
    let lab=cfg!(feature="convergence-typed-sql-lab");
    let id=if lab { "1" } else { "invalid" };
    for args in [
        vec!["--id",id,"--peers","1=127.0.0.1:9411","--data",p],
        vec!["--id",id,"--peers","1=127.0.0.1:9411,2=127.0.0.1:9412,3=127.0.0.1:9413","--data",p],
        vec!["--invalid-flag",p],vec!["migrate-incremental","--data",p],
    ] {
        let out=Command::new(env!("CARGO_BIN_EXE_titan")).args(args).output().unwrap();
        assert!(!out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stderr).contains("offline Engine laboratory"),lab);
        if lab {assert_eq!(out.status.code(),Some(78));}
        assert!(!absent.exists());
    }
}

#[test]
#[ignore = "run in lab then ordinary build with the same fresh TITAN_DECIMAL_TEST_HANDOFF directory"]
fn cross_build_decimal_store_and_snapshot() {
    let root=std::path::PathBuf::from(std::env::var_os("TITAN_DECIMAL_TEST_HANDOFF").expect("fresh shared synthetic fixture directory"));
    let p=root.join("engine"); let s=root.join("snapshot.bin");
    #[cfg(feature="convergence-typed-sql-lab")]
    {
        assert!(!p.exists() && !s.exists());
        let mut e=Engine::create_typed_lab(&p).unwrap();
        e.apply(1,&cmd(SCHEMA,vec![])).unwrap().unwrap();
        e.apply(2,&cmd("INSERT INTO wallet VALUES (1,DECIMAL($1),'x')",vec![json!(BIG)])).unwrap().unwrap();
        e.checkpoint().unwrap();
        std::fs::write(&s,e.export_snapshot().unwrap()).unwrap();
    }
    #[cfg(not(feature="convergence-typed-sql-lab"))]
    {
        assert!(p.is_dir() && s.is_file());
        let msg=Engine::open(p).err().expect("ordinary open must refuse lab data").to_string();
        assert!(msg.contains("marked offline typed SQL lab"),"{msg}");
        let mut e=Engine::open(root.join("ordinary")).unwrap();
        e.apply(1,&cmd("CREATE TABLE other (id BIGINT PRIMARY KEY)",vec![])).unwrap().unwrap();
        let initial=e.export_snapshot().unwrap();
        let msg=e.install_snapshot(2,&std::fs::read(s).unwrap()).unwrap_err().to_string();
        assert!(msg.contains("Numeric38x12") && msg.contains("unknown variant"),"{msg}");
        assert_eq!(e.applied_index(),1);
        assert!(e.export_snapshot().unwrap()==initial);
    }
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn catalog_and_snapshot_reject_semantically_invalid_exact_default() {
    use sha2::{Digest,Sha256};
    let temp=tempdir().unwrap();
    let mut source=Engine::create_typed_lab(temp.path().join("source")).unwrap();
    source.apply(1,&cmd(SCHEMA,vec![])).unwrap().unwrap();
    let good=source.export_snapshot().unwrap();
    let meta_len=u64::from_le_bytes(good[8..16].try_into().unwrap()) as usize;
    let db_len_at=16+meta_len;
    let db_at=db_len_at+8;
    let db_len=u64::from_le_bytes(good[db_len_at..db_at].try_into().unwrap()) as usize;
    assert_eq!(db_at+db_len+32,good.len(),"fixture must contain one image and no receipts");
    let image=std::str::from_utf8(&good[db_at..db_at+db_len]).unwrap();
    let old=r#""name":"bal","kind":"Numeric38x12","primary":false,"unique":false,"nullable":true,"reference":null,"default":null"#;
    let new=r#""name":"bal","kind":"Numeric38x12","primary":false,"unique":false,"nullable":true,"reference":null,"default":{"$numeric_38_12":"1"}"#;
    assert_eq!(image.matches(old).count(),1);
    let invalid=image.replacen(old,new,1);
    let db:Database=serde_json::from_str(&invalid).unwrap();
    assert!(db.check().unwrap_err().contains("cannot have explicit defaults"));
    let mut sealed=good[..db_len_at].to_vec();
    sealed.extend_from_slice(&(invalid.len() as u64).to_le_bytes());
    sealed.extend_from_slice(invalid.as_bytes());
    let digest=Sha256::digest(&sealed);
    sealed.extend_from_slice(&digest);

    let mut dest=Engine::create_typed_lab(temp.path().join("dest")).unwrap();
    let before=dest.export_snapshot().unwrap();
    let err=dest.install_snapshot(1,&sealed).unwrap_err();
    assert!(err.to_string().contains("cannot have explicit defaults"),"{err}");
    assert_eq!(dest.applied_index(),0);
    assert_eq!(dest.export_snapshot().unwrap(),before);
    dest.install_snapshot(1,&good).unwrap();
    assert_eq!(dest.export_snapshot().unwrap(),good);
}
