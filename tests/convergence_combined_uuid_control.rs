#![cfg(feature = "convergence-typed-sql-lab")]
//! Public SQL and physical storage tests for the bounded native UUID slice.
use serde_json::{json, Value as V};
use titan::sql::{run, Database};
use titan::tx::Engine;
use tempfile::tempdir;
const A: &str = "01234567-89ab-cdef-0123-456789abcdef";
const A_ALIAS: &str = "{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}";
const B: &str = "11234567-89ab-cdef-0123-456789abcdef";
const C: &str = "21234567-89ab-cdef-0123-456789abcdef";
fn ok(d: &mut Database,q: &str,p:&[V])-> V { run(d,q,p).unwrap_or_else(|e|panic!("{q}: {e}")) }
fn db()-> Database {
    let mut d=Database::default();
    ok(&mut d,"create table asset (id uuid primary key, tag uuid unique, note text)",&[]);
    d
}
#[test]
fn crud_and_indexes_have_value_equivalence_and_canonical_wire_text() {
    let mut d=db();
    ok(&mut d,"insert into asset values ($1,$2,'x'),($3,NULL,'y')",&[json!(A_ALIAS),json!(C),json!(B)]);
    let r=ok(&mut d,"select id,tag FROM asset WHERE $1 = id",&[json!(A_ALIAS)]);
    assert_eq!(r["rows"],json!([[A,C]]));
    assert!(r["plan"].as_array().unwrap().iter().any(|p|p["operator"].as_str().unwrap_or("").contains("Index")),"{}",r["plan"]);
    assert_eq!(ok(&mut d,"select id from asset where tag=$1",&[json!(C)])["rows"],json!([[A]]));
    assert_eq!(ok(&mut d,"select id from asset a where a.id >= $1 order by id",&[json!(A_ALIAS)])["rows"],json!([[A],[B]]));
    ok(&mut d,"update asset set note='new',tag=$1 where id=$2",&[json!(A_ALIAS),json!(A)]);
    assert_eq!(ok(&mut d,"select note from asset where tag=$1",&[json!(A)])["rows"],json!([["new"]]));
    ok(&mut d,"delete from asset where id=$1",&[json!(A_ALIAS)]);
    assert_eq!(ok(&mut d,"select * from asset",&[])["rows"],json!([[B,null,"y"]]));
    d.check().unwrap();
}
#[test]
fn duplicate_pk_unique_fk_restrict_and_null_are_atomic() {
    let mut d=db();
    ok(&mut d,"create table refs (id bigint primary key, aid uuid references asset(id))",&[]);
    ok(&mut d,"insert into asset values ($1,$2,'one')",&[json!(A),json!(C)]);
    ok(&mut d,"insert into refs values (1,$1),(2,NULL)",&[json!(A_ALIAS)]);
    for (q,p) in [
        ("insert into asset values ($1,NULL,'dupe pk')", vec![json!(A_ALIAS)]),
        ("insert into asset values ($1,$2,'dupe unique')", vec![json!(B),json!(C)]),
        ("insert into refs values (3,$1)", vec![json!(B)]),
        ("insert into asset values (NULL,NULL,'no')", vec![]),
        ("update asset set id=$1 where id=$2",vec![json!(B),json!(A_ALIAS)]),
        ("delete from asset where id=$1",vec![json!(A)]),
        ("create table clash (id text references asset(id))",vec![]),
        ("insert into asset values ($1,NULL,'ok'),($2,NULL,'bad')",vec![json!(B),json!("invalid")]),
    ] {
        let before=d.clone(); assert!(run(&mut d,q,&p).is_err(),"{q}"); assert_eq!(d,before); d.check().unwrap();
    }
    ok(&mut d,"delete from refs where aid=$1",&[json!(A_ALIAS)]);
    ok(&mut d,"delete from asset where id=$1",&[json!(A)]);
}
#[test]
fn invalid_formats_are_rejected_even_for_an_empty_table() {
    let mut d=db();
    for x in [json!(""),json!("abcdefghijklmnopqrstuvwxzzz01234"),json!("0123-456789ab-cdef0123456789abcdef-"),
        json!("0123456789abcdef0123456789abcde"),json!("0123456789abcdef0123456789abcdef0"),
        json!("01234567--89ab-cdef-0123-456789abcdef"),json!(" 01234567-89ab-cdef-0123-456789abcdef"),
        json!("{0123456789abcdef0123456789abcdef"),json!("0123456789abcdef0123456789abcdef}"),
        json!(2),json!(false),json!({"$uuid": "0123456789abcdef0123456789abcdef"}),json!(["no"])] {
        for q in ["select id from asset where id=$1", "update asset set tag=$1 where note='nothing'",
                  "delete from asset where id=$1","insert into asset values ($1,NULL,NULL)"] {
            assert!(run(&mut d,q,std::slice::from_ref(&x)).is_err(),"{q}: {x}");
        }
    }
}
#[test]
fn unsupported_shapes_and_generated_defaults_fail_before_execution() {
    let mut d=db();
    for q in [
        "create table unsupported (id UUID default gen_random_uuid())",
        "create table bad (id UUID default 'not a uuid')","create table bad (id UUID(16))",
        "select id from asset where id=note","select id from asset where id=3",
        "update asset set tag=note", "update asset set note=id",
        "select id from asset where id in ('x')","select id+1 from asset",
        "select a.id from asset a join asset b on a.id=b.id",
        "select * from (select id from asset) s","select (select id from asset)",
        "with x as (select id from asset) select * from x", "select id from asset group by id",
        "update asset set note='n' returning id","insert into asset values (NULL,NULL,'x') on conflict do nothing",
    ] { assert!(run(&mut d,q,&[]).is_err(),"{q} must fail"); }
    ok(&mut d,"create table defs (i bigint primary key, u uuid default '{0123456789ABCDEF0123456789ABCDEF}')",&[]);
    ok(&mut d,"insert into defs(i) values (1)",&[]);
    assert_eq!(ok(&mut d,"select u from defs",&[])["rows"],json!([[A]]));
}
#[test]
fn old_text_and_real_values_are_not_reinterpreted_and_bad_tag_is_rejected() {
    let mut d=Database::default();
    ok(&mut d,"create table old (id TEXT primary key, n REAL)",&[]);
    ok(&mut d,"insert into old values ($1,1.25)",&[json!(A_ALIAS)]);
    let old_data=serde_json::to_value(&d).unwrap();
    let mut reopened:Database=serde_json::from_value(old_data.clone()).unwrap();
    reopened.check().unwrap();
    assert_eq!(ok(&mut reopened,"select * from old",&[])["rows"],json!([[A_ALIAS,1.25]]));
    ok(&mut reopened,"create table ids (k UUID primary key)",&[]);
    ok(&mut reopened,"insert into ids values ($1)",&[json!(A_ALIAS)]);
    let mut raw=serde_json::to_value(&reopened).unwrap();
    assert_eq!(raw["tables"]["old"],old_data["tables"]["old"]);
    let key="u0123456789abcdef0123456789abcdef";
    assert_eq!(raw["tables"]["ids"]["rows"][key][0],json!({"$uuid":"0123456789abcdef0123456789abcdef"}));
    raw["tables"]["ids"]["rows"][key][0]=json!(A);
    let corrupt:Database=serde_json::from_value(raw).unwrap();
    assert!(corrupt.check().is_err());
}
fn cmd(sql: &str,p:Vec<V>)->V { json!({"type":"sql","sql":sql,"params":p}) }
#[test]
fn actual_wal_restart_checkpoint_and_snapshot_install_recover_exact_uuid_values() {
    let root=tempdir().unwrap();
    let path=root.path().join("node");
    let mut e=Engine::create_typed_lab(&path).unwrap();
    let mut i=0;
    for c in [
        cmd("create table asset (id UUID primary key, label text)",vec![]),
        cmd("insert into asset values ($1,'kept'),($2,'gone')",vec![json!(A_ALIAS),json!(B)]),
        cmd("update asset set label='after' where id=$1",vec![json!(A_ALIAS)]),
        cmd("delete from asset where id=$1",vec![json!(B)]),
    ] { i+=1; e.apply(i,&c).unwrap().unwrap(); }
    let before=e.export_snapshot().unwrap(); drop(e);
    let mut e=Engine::open(&path).unwrap();
    assert_eq!(e.export_snapshot().unwrap(),before);
    let read=cmd("select id,label from asset where id=$1",vec![json!(A_ALIAS)]);
    assert!(e.capture_indexed_read(&read).is_none());
    assert_eq!(e.read_committed(&read).unwrap()["rows"],json!([[A,"after"]]));
    e.checkpoint().unwrap(); drop(e);
    let e=Engine::open(&path).unwrap(); assert_eq!(e.export_snapshot().unwrap(),before);
    let dest=root.path().join("target"); let mut target=Engine::create_typed_lab(&dest).unwrap();
    target.install_snapshot(i,&before).unwrap(); drop(target);
    let target=Engine::open(&dest).unwrap(); assert_eq!(target.export_snapshot().unwrap(),before);
    assert_eq!(target.read_committed(&read).unwrap()["rows"],json!([[A,"after"]]));
}

#[test]
fn byte_order_and_indexed_range_match_independent_u128_oracle() {
    let mut d=db();
    let mut values=vec![0u128, 1, (1u128<<63)-1, 1u128<<63, (1u128<<64)-1,
        1u128<<64,(1u128<<127)-1,1u128<<127, u128::MAX];
    let mut x=0x9a78_3c11_0bf0_6613_1012_329b_be55_ce77u128;
    for _ in 0..96 {
        x = x.wrapping_mul(0xda94_2042_e4dd_58b5).wrapping_add(0x1f123bb5);
        values.push(x);
    }
    values.sort_unstable(); values.dedup();
    let format_uuid=|v:u128| {
        let s=format!("{v:032x}");
        format!("{}-{}-{}-{}-{}",&s[0..8],&s[8..12],&s[12..16],&s[16..20],&s[20..32])
    };
    for &v in values.iter().rev(){
        ok(&mut d,"insert into asset values ($1,NULL,NULL)",&[json!(format!("{v:032X}"))]);
    }
    let lower=1u128<<64;
    let r=ok(&mut d,"select id from asset where id >= $1 order by id",&[json!(format!("{lower:032X}"))]);
    let oracle:Vec<V>=values.iter().copied().filter(|v|*v>=lower).map(|v|json!([format_uuid(v)])).collect();
    assert_eq!(r["rows"],json!(oracle));
    let r=ok(&mut d,"select id from asset where id < $1 order by id desc",&[json!(format_uuid(lower))]);
    let oracle:Vec<V>=values.iter().rev().copied().filter(|v|*v<lower).map(|v|json!([format_uuid(v)])).collect();
    assert_eq!(r["rows"],json!(oracle)); d.check().unwrap();
}
#[test]
fn native_incremental_store_uses_full_image_fallback_and_reopens_correctly() {
    let root=tempdir().unwrap();
    let path=root.path().join("node");
    let mut e=Engine::create_typed_lab(&path).unwrap();
    e.apply(1,&cmd("create table asset (id bigint primary key, key_uuid UUID unique)",vec![])).unwrap().unwrap();
    e.migrate_incremental().unwrap();
    assert_eq!(e.stats()["incremental_sql"],json!(true));
    for (i,c) in [
        cmd("insert into asset values (1,$1)",vec![json!(A_ALIAS)]),
        cmd("update asset set key_uuid=$1 where id=1",vec![json!(C)]),
    ].iter().enumerate(){
        e.apply(i as u64+2,c).unwrap().unwrap();
        let stats=e.stats(); let p=&stats["last_local_apply"];
        assert_eq!(p["incremental"],false); assert_eq!(p["incremental_payload_bytes"],0);
        assert!(p["logical_image_bytes"].as_u64().unwrap()>0);
    }
    let snap=e.export_snapshot().unwrap(); drop(e);
    let e=Engine::open(&path).unwrap(); assert_eq!(e.export_snapshot().unwrap(),snap);
    assert_eq!(e.read_committed(&cmd("select id from asset where key_uuid=$1",vec![json!(C)])).unwrap()["rows"],json!([[1]]));
    assert_eq!(e.read_committed(&cmd("select id from asset where key_uuid=$1",vec![json!(A)])).unwrap()["rows"],json!([]));
}
