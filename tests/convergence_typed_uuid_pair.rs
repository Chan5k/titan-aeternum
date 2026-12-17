use serde_json::json;
#[cfg(feature = "convergence-uuid-composite-fk-lab")]
use serde_json::Value as V;
use std::path::Path;
use titan::{sql::{run, Database}, tx::Engine};

const MARK: &str = ".titan-offline-typed-lab-v1";
#[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
const PAIR_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-UUID-PAIR-V1";
#[cfg(feature = "convergence-uuid-composite-cascade-lab")]
const PAIR_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-UUID-PAIR-CASCADE-V1";
#[cfg(feature = "convergence-uuid-composite-fk-lab")]
const PREVIOUS_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-LAB-V1";

fn extents(p: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(p).unwrap().map(|e| {
        let path=e.unwrap().path();
        (path.file_name().unwrap().to_string_lossy().to_string(),std::fs::read(path).unwrap())
    }).collect();
    files.sort();
    files
}

#[cfg(feature = "convergence-uuid-composite-fk-lab")]
mod enabled {
    use super::*;
    const A: &str = "01234567-89ab-cdef-0123-456789abcdef";
    const A_ALT: &str = "{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}";
    const B: &str = "81234567-89ab-cdef-0123-456789abcdef";
    const C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    const PARENT: &str = "CREATE TABLE p (id BIGINT PRIMARY KEY, tenant UUID NOT NULL, item UUID NOT NULL, CONSTRAINT p_fit UNIQUE (tenant,item))";
    const CHILD: &str = "CREATE TABLE c (id BIGINT PRIMARY KEY, tenant UUID, item UUID, FOREIGN KEY (tenant,item) REFERENCES p(tenant,item) MATCH SIMPLE ON DELETE NO ACTION)";

    fn execute(db:&mut Database,sql:&str,params:&[V]) -> V {
        run(db,sql,params).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    fn reject(db:&mut Database,sql:&str,params:&[V],needle:&str) {
        let before=serde_json::to_vec(db).unwrap();
        let err=run(db,sql,params).unwrap_err();
        assert!(err.contains(needle),"{sql}: {err} did not include {needle}");
        assert_eq!(serde_json::to_vec(db).unwrap(),before);
    }
    fn setup() -> Database {
        let mut db=Database::default();
        for ddl in [PARENT,CHILD] {execute(&mut db,ddl,&[]);}
        execute(&mut db,"INSERT INTO p VALUES (1,$1,$2),(2,$1,$3),(3,$2,$2)",
            &[json!(A),json!(B),json!(C)]);
        db
    }
    #[test]
    fn exact_ordered_pairs_repeat_components_but_reject_duplicates_and_cross_pairs() {
        let mut db=setup();
        assert_eq!(execute(&mut db,"SELECT id FROM p ORDER BY id",&[])["rows"],json!([[1],[2],[3]]));
        reject(&mut db,"INSERT INTO p VALUES (4,$1,$2)",&[json!(A_ALT),json!(B)],"duplicate composite");
        reject(&mut db,"INSERT INTO p VALUES (4,$1,$2),(5,$1,$2)",&[json!(B),json!(C)],"duplicate composite");
        for (i,pair) in [[A_ALT,B],[A,C],[B,B]].iter().enumerate() {
            execute(&mut db,"INSERT INTO c VALUES ($1,$2,$3)",
                &[json!(i+1),json!(pair[0]),json!(pair[1])]);
        }
        reject(&mut db,"INSERT INTO c VALUES (4,$1,$2)",&[json!(B),json!(C)],"composite foreign key");
        reject(&mut db,"INSERT INTO c VALUES (4,$1,$2),(5,$2,$1)",&[json!(A_ALT),json!(B)],"composite foreign key");
        reject(&mut db,"UPDATE p SET item=$1 WHERE id=2",&[json!(B)],"duplicate composite");
        reject(&mut db,"UPDATE p SET item=$1 WHERE id=2",&[json!(A)],"composite foreign key");
        reject(&mut db,"DELETE FROM p WHERE id<3",&[],"composite foreign key");
        reject(&mut db,"DROP TABLE p",&[],"composite foreign key");
        let p=execute(&mut db,"SELECT id,tenant,item FROM p ORDER BY id",&[]);
        assert_eq!(p["rows"],json!([[1,A,B],[2,A,C],[3,B,B]]));
        db.check().unwrap();
    }
    #[test]
    fn match_simple_nulls_and_native_postimage_updates() {
        let mut db=setup();
        execute(&mut db,"INSERT INTO c VALUES (1,NULL,$1),(2,$1,NULL),(3,NULL,NULL)",&[json!(C)]);
        reject(&mut db,"UPDATE c SET tenant=$1 WHERE id=1",&[json!(C)],"composite foreign key");
        execute(&mut db,"UPDATE c SET tenant=$1 WHERE id=1",&[json!(A_ALT)]);
        reject(&mut db,"UPDATE c SET item=$1 WHERE id<=2",&[json!(B)],"composite foreign key");
        reject(&mut db,"INSERT INTO c VALUES (4,NULL,7)",&[],"UUID");
        execute(&mut db,"UPDATE c SET item=NULL WHERE id=1",&[]);
        assert_eq!(execute(&mut db,"DELETE FROM p WHERE id=2",&[])["affected"],1);
        assert_eq!(execute(&mut db,"SELECT id,tenant,item FROM c ORDER BY id",&[])["rows"],
            json!([[1,A,null],[2,C,null],[3,null,null]]));
        db.check().unwrap();
    }
    #[test]
    fn narrow_ddl_rejects_order_type_nullable_primary_self_and_other_actions() {
        let mut db=setup();
        for q in [
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(item,tenant))",
            "CREATE TABLE bad (x UUID, y TEXT, FOREIGN KEY (x,y) REFERENCES p(tenant,item))",
            "CREATE TABLE bad (x UUID, FOREIGN KEY (x,x) REFERENCES p(tenant,item))",
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant))",
            #[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) ON DELETE CASCADE)",
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) ON DELETE SET NULL)",
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) ON DELETE RESTRICT)",
            #[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) ON UPDATE NO ACTION)",
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) MATCH FULL)",
            "CREATE TABLE bad (x UUID, y UUID, FOREIGN KEY (x,y) REFERENCES p(tenant,item) DEFERRABLE)",
            "CREATE TABLE bad (x UUID NOT NULL, y UUID, UNIQUE (x,y))",
            "CREATE TABLE bad (x UUID NOT NULL, y UUID NOT NULL, PRIMARY KEY (x,y))",
            "CREATE TABLE bad (x UUID NOT NULL, y UUID NOT NULL, UNIQUE (x,y), FOREIGN KEY (y,x) REFERENCES bad(x,y))",
            "ALTER TABLE c ADD COLUMN x UUID",
        ] {
            let before=serde_json::to_vec(&db).unwrap();
            assert!(run(&mut db,q,&[]).is_err(),"{q}");
            assert_eq!(serde_json::to_vec(&db).unwrap(),before);
        }
    }
    #[test]
    fn scalar_cascade_checks_every_retained_composite_reference_before_publish() {
        let mut db=Database::default();
        for ddl in [
            "CREATE TABLE trunk (id BIGINT PRIMARY KEY)",
            "CREATE TABLE p (id BIGINT PRIMARY KEY REFERENCES trunk(id) ON DELETE CASCADE, a UUID NOT NULL, b UUID NOT NULL, UNIQUE (a,b))",
            "CREATE TABLE kept (id BIGINT PRIMARY KEY, a UUID, b UUID, FOREIGN KEY (a,b) REFERENCES p(a,b))",
            "CREATE TABLE along (id BIGINT PRIMARY KEY REFERENCES trunk(id) ON DELETE CASCADE, a UUID, b UUID, FOREIGN KEY (a,b) REFERENCES p(a,b))",
        ] {execute(&mut db,ddl,&[]);}
        execute(&mut db,"INSERT INTO trunk VALUES (1),(2)",&[]);
        execute(&mut db,"INSERT INTO p VALUES (1,$1,$2),(2,$1,$3)",&[json!(A),json!(B),json!(C)]);
        execute(&mut db,"INSERT INTO kept VALUES (1,$1,$2)",&[json!(A),json!(B)]);
        execute(&mut db,"INSERT INTO along VALUES (2,$1,$2)",&[json!(A),json!(C)]);
        reject(&mut db,"DELETE FROM trunk",&[],"composite foreign key from kept");
        assert_eq!(execute(&mut db,"SELECT id FROM along",&[])["rows"],json!([[2]]));
        assert_eq!(execute(&mut db,"DELETE FROM trunk WHERE id=2",&[])["affected"],1);
        assert_eq!(execute(&mut db,"SELECT id FROM along",&[])["rows"],json!([]));
        assert_eq!(execute(&mut db,"SELECT id FROM p",&[])["rows"],json!([[1]]));
        db.check().unwrap();
    }
    #[test]
    fn physical_descriptor_shape_and_invalid_cold_images_reject() {
        let mut db=setup();
        execute(&mut db,"INSERT INTO c VALUES (1,$1,$2)",&[json!(A),json!(B)]);
        let valid=serde_json::to_value(&db).unwrap();
        assert_eq!(valid["tables"]["p"]["cols"][1]["reference"],json!({"uuid_pair_key":"item"}));
        assert_eq!(valid["tables"]["c"]["cols"][1]["reference"],
            json!({"uuid_pair_no_action":{"child_second":"item","parent":"p","columns":["tenant","item"]}}));
        let rebuilt: Database=serde_json::from_value(valid.clone()).unwrap();
        rebuilt.check().unwrap();

        let mut manifest=valid.clone();
        manifest["tables"]["c"]["cols"][1]["reference"]["uuid_pair_no_action"]["columns"]=json!(["item","tenant"]);
        let malformed: Database=serde_json::from_value(manifest).unwrap();
        assert!(malformed.check().unwrap_err().contains("ordered candidate key"));

        let mut missing=valid.clone();
        let target=missing["tables"]["c"]["rows"].as_object_mut().unwrap().values_mut().next().unwrap();
        target[1]=json!({"$uuid":"8123456789abcdef0123456789abcdef"});
        target[2]=json!({"$uuid":"ffffffffffffffffffffffffffffffff"});
        let dangling: Database=serde_json::from_value(missing).unwrap();
        assert!(dangling.check().unwrap_err().contains("composite foreign key"));

        let mut duplicate=valid;
        let entries=duplicate["tables"]["p"]["rows"].as_object_mut().unwrap();
        let mut row=entries.values().next().unwrap().clone();
        row[0]=json!(4);
        entries.insert("i8000000000000004".into(),row);
        let invalid: Database=serde_json::from_value(duplicate).unwrap();
        assert!(invalid.check().unwrap_err().contains("duplicate composite UUID"),"{:?}",invalid.check());
    }
    fn apply(engine:&mut Engine,text:&str,params:&[V]) -> Result<V,String> {
        engine.apply(engine.applied_index()+1,&json!({"type":"sql","sql":text,"params":params})).unwrap()
    }
    fn durable(path:&Path) {
        let mut e=Engine::create_typed_lab(path).unwrap();
        for ddl in [PARENT,CHILD] {apply(&mut e,ddl,&[]).unwrap();}
        apply(&mut e,"INSERT INTO p VALUES (1,$1,$2),(2,$1,$3),(3,$2,$2)",&[json!(A_ALT),json!(B),json!(C)]).unwrap();
        apply(&mut e,"INSERT INTO c VALUES (1,$1,$2),(2,NULL,$3)",&[json!(A),json!(B),json!(C)]).unwrap();
        assert!(apply(&mut e,"UPDATE p SET item=$1 WHERE id=1",&[json!(A)]).unwrap_err().contains("composite foreign key"));
        let saved=e.export_snapshot().unwrap();
        assert_eq!(e.stats()["incremental_sql"],false);
        drop(e);
        let e=Engine::open(path).unwrap();
        assert_eq!(e.export_snapshot().unwrap(),saved);
        let read=e.read_committed(&json!({"type":"sql","sql":"SELECT id,tenant,item FROM c ORDER BY id"})).unwrap();
        assert_eq!(read["rows"],json!([[1,A,B],[2,null,C]]));
    }
    #[test]
    fn native_full_image_wal_cold_reopen_and_earlier_lab_marker_denial() {
        let home=tempfile::tempdir().unwrap();
        let path=home.path().join("new-pair");
        durable(&path);
        assert_eq!(std::fs::read(path.join(MARK)).unwrap(),PAIR_MAGIC);
        let before=home.path().join("previous-lab");
        std::fs::create_dir(&before).unwrap();
        std::fs::write(before.join(MARK),PREVIOUS_MAGIC).unwrap();
        let exact=extents(&before);
        assert!(Engine::open(&before).err().unwrap().to_string().contains("invalid TITAN offline typed SQL lab marker"));
        assert_eq!(extents(&before),exact);
    }
    #[test]
    #[ignore="explicit isolated warm/cold binary handoff uses a caller-owned disposable path"]
    fn pair_handoff_create_exact_scope() {
        let p=std::env::var_os("TITAN_UUID_PAIR_HANDOFF").expect("disposable fixture path");
        let p=Path::new(&p);
        assert!(!p.exists());
        durable(p);
    }
}

#[cfg(not(feature = "convergence-uuid-composite-fk-lab"))]
#[test]
fn previous_modes_reject_pair_grammar_descriptors_and_marker_before_store() {
    let mut db=Database::default();
    assert!(run(&mut db,"CREATE TABLE p (a UUID NOT NULL,b UUID NOT NULL, UNIQUE(a,b))",&[]).is_err());
    run(&mut db,"CREATE TABLE p (a BIGINT PRIMARY KEY)",&[]).unwrap();
    let mut shape=serde_json::to_value(&db).unwrap();
    shape["tables"]["p"]["cols"][0]["reference"]=json!({"uuid_pair_key":"b"});
    assert!(serde_json::from_value::<Database>(shape.clone()).is_err());
    shape["tables"]["p"]["cols"][0]["reference"]=json!({"uuid_pair_no_action":{"child_second":"b","parent":"q","columns":["a","b"]}});
    assert!(serde_json::from_value::<Database>(shape).is_err());
    let d=tempfile::tempdir().unwrap();
    std::fs::write(d.path().join(MARK),PAIR_MAGIC).unwrap();
    let before=extents(d.path());
    assert!(Engine::open(d.path()).is_err());
    assert_eq!(extents(d.path()),before);
}

#[cfg(not(feature = "convergence-uuid-composite-fk-lab"))]
#[test]
#[ignore="explicit binary handoff verifies a caller-owned completed composite fixture"]
fn pair_handoff_refuse_incompatible_binary() {
    let p=std::env::var_os("TITAN_UUID_PAIR_HANDOFF").expect("disposable fixture path");
    let p=Path::new(&p);
    let before=extents(p);
    assert!(before.len()>1 && before.iter().any(|(name,data)|name==MARK && data==PAIR_MAGIC));
    let err=Engine::open(p).err().expect("older build must refuse");
    let expected=if cfg!(feature="convergence-typed-sql-lab") {"invalid TITAN offline typed SQL lab marker"}
        else {"marked offline typed SQL lab directory"};
    assert!(err.to_string().contains(expected),"{err}");
    assert_eq!(extents(p),before);
}
