//! Public SQL, actual Engine durability, and cross-artifact offline boundary.
use serde_json::{json, Value as V};
use std::process::Command;
use tempfile::tempdir;
use titan::{sql::{run, Database}, tx::Engine};

const SCHEMA: &str = "CREATE TABLE wallet (id UUID PRIMARY KEY, receipt UUID UNIQUE, qty NUMERIC(38,12), credits NUMERIC(38,12) NOT NULL, memo TEXT)";
#[cfg(feature="convergence-typed-sql-lab")]
const A: &str = "01234567-89ab-cdef-0123-456789abcdef";
#[cfg(feature="convergence-typed-sql-lab")]
const A_ALT: &str = "{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}";
#[cfg(feature="convergence-typed-sql-lab")]
const B: &str = "11234567-89ab-cdef-0123-456789abcdef";
#[cfg(feature="convergence-typed-sql-lab")]
const C: &str = "21234567-89ab-cdef-0123-456789abcdef";
#[cfg(feature="convergence-typed-sql-lab")]
const MAX: &str = "99999999999999999999999999.999999999999";
#[cfg(feature="convergence-typed-sql-lab")]
const BIG: &str = "9007199254740993.000000000001";
#[cfg(feature="convergence-typed-sql-lab")]
const NEG: &str = "-9007199254740993.000000000003";
fn cmd(s: &str, p: Vec<V>) -> V { json!({"type":"sql","sql":s,"params":p}) }

#[cfg(feature="convergence-typed-sql-lab")]
fn exec(d: &mut Database, s: &str, p: &[V]) -> V { run(d,s,p).unwrap_or_else(|e|panic!("{s}: {e}")) }
#[cfg(feature="convergence-typed-sql-lab")]
fn sample() -> Database {
    let mut d=Database::default();
    exec(&mut d,SCHEMA,&[]);
    exec(&mut d,"INSERT INTO wallet VALUES ($1,$2,DECIMAL($3),DECIMAL('1'),'alpha'),($4,NULL,DECIMAL($5),DECIMAL('2'),'beta'),($2,NULL,NULL,DECIMAL('3'),'gamma')",
        &[json!(A_ALT),json!(C),json!(BIG),json!(B),json!(NEG)]);
    d
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn same_row_uuid_index_exact_arithmetic_and_two_distinct_orders() {
    let mut d=sample();
    let result=exec(&mut d,"SELECT id,qty,credits,qty + DECIMAL('0.000000000001') FROM wallet WHERE $1=id AND qty>DECIMAL('2') AND credits < qty",
        &[json!(A_ALT)]);
    assert_eq!(result["rows"],json!([[A,BIG,"1.000000000000","9007199254740993.000000000002"]]));
    assert!(result["plan"].as_array().unwrap().iter().any(|r|r["operator"].as_str().unwrap_or("").contains("Index")),"{}",result["plan"]);
    assert_eq!(exec(&mut d,"SELECT id,qty FROM wallet WHERE receipt=$1 AND credits = DECIMAL('1')",&[json!(C)])["rows"],json!([[A,BIG]]));
    assert_eq!(exec(&mut d,"SELECT id FROM wallet ORDER BY id",&[])["rows"],json!([[A],[B],[C]]));
    assert_eq!(exec(&mut d,"SELECT id FROM wallet ORDER BY qty",&[])["rows"],json!([[B],[A],[C]]));
    assert_eq!(exec(&mut d,"SELECT receipt,qty + DECIMAL('1') FROM wallet WHERE qty IS NULL AND id >= $1",&[json!(B)])["rows"],json!([[null,null]]));
    let r=exec(&mut d,"UPDATE wallet SET qty=qty-DECIMAL('0.000000000002'), credits=credits+DECIMAL($1), memo='after' WHERE id=$2 AND qty>=DECIMAL($3)",
        &[json!("0.000000000001"),json!(A_ALT),json!(BIG)]);
    assert_eq!(r["affected"],1);
    assert_eq!(exec(&mut d,"SELECT id,qty,credits,memo FROM wallet WHERE id=$1",&[json!(A)])["rows"],
        json!([[A,"9007199254740992.999999999999","1.000000000001","after"]]));
    let r=exec(&mut d,"DELETE FROM wallet WHERE id=$1 AND qty < DECIMAL('0')",&[json!(B)]);
    assert_eq!(r["affected"],1);
    assert_eq!(exec(&mut d,"SELECT id FROM wallet ORDER BY id",&[])["rows"],json!([[A],[C]]));
    d.check().unwrap();
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn mixed_coercions_and_invalid_values_fail_even_when_a_probe_is_empty() {
    let mut d=Database::default();
    exec(&mut d,SCHEMA,&[]);
    let before=serde_json::to_vec(&d).unwrap();
    for q in [
        "SELECT id FROM wallet WHERE id=qty",
        "SELECT id FROM wallet WHERE id=memo",
        "SELECT id FROM wallet WHERE id=DECIMAL('123')",
        "SELECT id FROM wallet WHERE qty = memo",
        "SELECT id FROM wallet WHERE qty = '123'",
        "SELECT id FROM wallet WHERE qty = 123",
        "SELECT id FROM wallet WHERE id='broken' AND qty>DECIMAL('0')",
        "SELECT id FROM wallet WHERE id='01234567-89ab-cdef-0123-456789abcdef' AND qty>DECIMAL('0.0000000000001')",
        "SELECT id FROM wallet WHERE qty>DECIMAL(1.0)",
        "SELECT id+DECIMAL('1') FROM wallet",
        "SELECT credits*DECIMAL('1') FROM wallet",
        "UPDATE wallet SET id=qty",
        "UPDATE wallet SET qty=id",
        "UPDATE wallet SET credits=memo",
        "UPDATE wallet SET memo=id",
        "UPDATE wallet SET memo=qty",
        "UPDATE wallet SET qty=$1",
        "INSERT INTO wallet VALUES ('01234567-89ab-cdef-0123-456789abcdef',NULL,0,DECIMAL('1'),'raw')",
        "INSERT INTO wallet VALUES ('01234567-89ab-cdef-0123-456789abcdef',NULL,NULL,NULL,'raw')",
        "SELECT a.id FROM wallet a JOIN wallet b ON a.id=b.id",
    ] { assert!(run(&mut d,q,&[json!("1")]).is_err(),"{q}"); }
    for raw in [json!(9007199254740993_i64),json!(0.1),json!({"$numeric_38_12":"1"}),json!({"$uuid":"0123456789abcdef0123456789abcdef"})] {
        assert!(run(&mut d,"SELECT id FROM wallet WHERE credits=DECIMAL($1)",std::slice::from_ref(&raw)).is_err());
        assert!(run(&mut d,"SELECT id FROM wallet WHERE id=$1",std::slice::from_ref(&raw)).is_err());
    }
    assert_eq!(serde_json::to_vec(&d).unwrap(),before);
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn mixed_statement_constraints_are_atomic_at_exact_bounds() {
    let mut d=sample();
    exec(&mut d,"UPDATE wallet SET credits=DECIMAL($1) WHERE id=$2",&[json!(MAX),json!(C)]);
    let before=serde_json::to_vec(&d).unwrap();
    for (q,p) in [
        ("UPDATE wallet SET credits=credits+DECIMAL('0.000000000001')",vec![]),
        ("INSERT INTO wallet VALUES ($1,NULL,DECIMAL('1'),DECIMAL('1'),'dupe')",vec![json!(A_ALT)]),
        ("UPDATE wallet SET receipt=$1 WHERE id=$2",vec![json!(C),json!(B)]),
    ] { assert!(run(&mut d,q,&p).is_err(),"{q}"); assert_eq!(serde_json::to_vec(&d).unwrap(),before); }
    let raw=serde_json::to_value(&d).unwrap();
    let wallet=&raw["tables"]["wallet"];
    assert_eq!(wallet["cols"][0]["kind"],"Uuid");
    assert_eq!(wallet["cols"][2]["kind"],"Numeric38x12");
    let row=&wallet["rows"]["u0123456789abcdef0123456789abcdef"];
    assert_eq!(row[0],json!({"$uuid":"0123456789abcdef0123456789abcdef"}));
    assert_eq!(row[2],json!({"$numeric_38_12":"9007199254740993000000000001"}));
    let mut readonly:Database=serde_json::from_value(raw).unwrap();
    readonly.check().unwrap();
    assert_eq!(exec(&mut readonly,"SELECT id,qty FROM wallet WHERE id=$1",&[json!(A_ALT)])["rows"],json!([[A,BIG]]));
}

#[cfg(feature="convergence-typed-sql-lab")]
fn engine_fixture(path: &std::path::Path) -> Engine {
    let mut e=Engine::create_typed_lab(path).unwrap();
    e.apply(1,&cmd(SCHEMA,vec![])).unwrap().unwrap();
    e.migrate_incremental().unwrap();
    e.apply(2,&cmd("INSERT INTO wallet VALUES ($1,$2,DECIMAL($3),DECIMAL('1'),'before'),($4,NULL,DECIMAL('0'),DECIMAL('0'),'gone')",
        vec![json!(A_ALT),json!(C),json!(BIG),json!(B)])).unwrap().unwrap();
    e.apply(3,&cmd("UPDATE wallet SET credits=credits+DECIMAL('0.000000000001'),memo='after' WHERE id=$1 AND qty>=DECIMAL($2)",
        vec![json!(A_ALT),json!(BIG)])).unwrap().unwrap();
    let r=e.stats();
    assert_eq!(r["incremental_sql"],true);
    assert_eq!(r["last_local_apply"]["incremental"],false);
    assert_eq!(r["last_local_apply"]["incremental_payload_bytes"],0);
    assert!(r["last_local_apply"]["logical_image_bytes"].as_u64().unwrap()>0);
    e.apply(4,&cmd("DELETE FROM wallet WHERE credits=DECIMAL('0') AND id=$1",vec![json!(B)])).unwrap().unwrap();
    e
}
#[cfg(feature="convergence-typed-sql-lab")]
fn mixed_rows(e: &Engine) -> V {
    let q=cmd("SELECT id,receipt,qty,credits,memo FROM wallet WHERE id=$1 AND qty > DECIMAL('1')",vec![json!(A_ALT)]);
    assert!(e.capture_indexed_read(&q).is_none());
    e.read_committed(&q).unwrap()["rows"].clone()
}

#[cfg(feature="convergence-typed-sql-lab")]
#[test]
fn mixed_wal_cold_reopen_checkpoint_and_snapshot() {
    let d=tempdir().unwrap();
    let p=d.path().join("one");
    let e=engine_fixture(&p);
    let expected=json!([[A,C,BIG,"1.000000000001","after"]]);
    assert_eq!(mixed_rows(&e),expected);
    let snap=e.export_snapshot().unwrap(); drop(e);
    let mut e=Engine::open(&p).unwrap(); assert_eq!(e.export_snapshot().unwrap(),snap);
    assert_eq!(mixed_rows(&e),expected);
    e.checkpoint().unwrap(); drop(e);
    let e=Engine::open(&p).unwrap(); assert_eq!(e.export_snapshot().unwrap(),snap);
    assert_eq!(mixed_rows(&e),expected);
    let p2=d.path().join("two"); let mut dest=Engine::create_typed_lab(&p2).unwrap();
    dest.install_snapshot(4,&snap).unwrap(); drop(dest);
    let dest=Engine::open(&p2).unwrap(); assert_eq!(dest.export_snapshot().unwrap(),snap);
    assert_eq!(mixed_rows(&dest),expected);
}

#[cfg(not(feature="convergence-typed-sql-lab"))]
#[test]
fn ordinary_parser_and_catalog_remain_legacy() {
    let mut d=Database::default();
    run(&mut d,"CREATE TABLE legacy (id BIGINT PRIMARY KEY, credits NUMERIC DEFAULT 1.25, qty DECIMAL DEFAULT 0.1)",&[]).unwrap();
    run(&mut d,"INSERT INTO legacy(id) VALUES (1)",&[]).unwrap();
    let before=serde_json::to_value(&d).unwrap();
    assert_eq!(before["tables"]["legacy"]["cols"][1]["kind"],"Real");
    assert_eq!(before["tables"]["legacy"]["cols"][2]["kind"],"Real");
    for q in [SCHEMA,"CREATE TABLE decimal_only (qty NUMERIC(38,12))","CREATE TABLE uuid_only (id UUID)","SELECT DECIMAL('1')"] {
        assert!(run(&mut d,q,&[]).is_err(),"{q}");
    }
    assert_eq!(serde_json::to_value(&d).unwrap(),before);
}
#[test]
fn lab_binary_never_opens_store_or_binds() {
    let d=tempdir().unwrap();
    let p=d.path().join("not-created"); let s=p.to_str().unwrap();
    let lab=cfg!(feature="convergence-typed-sql-lab");
    let id=if lab { "1" } else {"invalid-id"};
    for args in [
        vec!["--id",id,"--peers","1=127.0.0.1:9411","--data",s],
        vec!["--id",id,"--peers","1=127.0.0.1:9411,2=127.0.0.1:9412,3=127.0.0.1:9413","--data",s],
        vec!["--bad-flag",s], vec!["migrate-incremental","--data",s],
    ] {
        let c=Command::new(env!("CARGO_BIN_EXE_titan")).args(args).output().unwrap();
        assert!(!c.status.success() && !p.exists());
        assert_eq!(String::from_utf8_lossy(&c.stderr).contains("offline Engine laboratory"),lab);
        if lab {assert_eq!(c.status.code(),Some(78));}
    }
}
#[test]
#[ignore = "run in lab then ordinary build with a new shared TITAN_COMBINED_TEST_HANDOFF directory"]
fn cross_build_rejects_mixed_store_and_snapshot() {
    let p=std::path::PathBuf::from(std::env::var_os("TITAN_COMBINED_TEST_HANDOFF").expect("fresh shared synthetic fixture directory"));
    let store=p.join("engine"); let path=p.join("snapshot.bin");
    #[cfg(feature="convergence-typed-sql-lab")]
    {
        assert!(!store.exists() && !path.exists());
        let mut e=engine_fixture(&store);
        e.checkpoint().unwrap();
        std::fs::write(&path,e.export_snapshot().unwrap()).unwrap();
    }
    #[cfg(not(feature="convergence-typed-sql-lab"))]
    {
        assert!(store.is_dir() && path.is_file());
        let err=Engine::open(store).err().expect("ordinary open must refuse lab data").to_string();
        assert!(err.contains("marked offline typed SQL lab"),"{err}");
        let mut dest=Engine::open(p.join("ordinary")).unwrap();
        dest.apply(1,&cmd("CREATE TABLE old (id BIGINT PRIMARY KEY)",vec![])).unwrap().unwrap();
        let before=dest.export_snapshot().unwrap();
        let err=dest.install_snapshot(4,&std::fs::read(path).unwrap()).unwrap_err().to_string();
        assert!(err.contains("unknown variant") && err.contains("Uuid"),"{err}");
        assert_eq!(dest.applied_index(),1);
        assert!(dest.export_snapshot().unwrap()==before);
    }
}
