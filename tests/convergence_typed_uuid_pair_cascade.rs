use serde_json::json;
use std::path::Path;
use titan::{sql::{run, Database}, tx::Engine};

const MARK: &str = ".titan-offline-typed-lab-v1";
const CASCADE_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-UUID-PAIR-CASCADE-V1";

fn extents(p: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(p).unwrap().map(|e| {
        let path=e.unwrap().path();
        (path.file_name().unwrap().to_string_lossy().to_string(),std::fs::read(path).unwrap())
    }).collect();
    files.sort();
    files
}

#[cfg(feature = "convergence-uuid-composite-cascade-lab")]
mod enabled {
    use super::*;
    use serde_json::Value as V;

    const A: &str = "01234567-89ab-cdef-0123-456789abcdef";
    const A_ALT: &str = "{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}";
    const B: &str = "81234567-89ab-cdef-0123-456789abcdef";
    const C: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    const PARENT: &str = "CREATE TABLE p (id BIGINT PRIMARY KEY, tenant UUID NOT NULL, item UUID NOT NULL, UNIQUE(tenant,item))";
    const CHILD: &str = "CREATE TABLE c (id BIGINT PRIMARY KEY, tenant UUID, item UUID, FOREIGN KEY(tenant,item) REFERENCES p(tenant,item) MATCH SIMPLE ON DELETE CASCADE ON UPDATE NO ACTION)";

    fn exec(db:&mut Database,q:&str,p:&[V]) -> V {
        run(db,q,p).unwrap_or_else(|e| panic!("{q}: {e}"))
    }
    fn rejects(db:&mut Database,q:&str,p:&[V],needle:&str) {
        let original=db.clone();
        let err=run(db,q,p).unwrap_err();
        assert!(err.contains(needle),"{q}: {err} did not include {needle}");
        assert_eq!(*db,original,"{q} changed visible state");
    }
    fn rows(db:&mut Database,q:&str)->V { exec(db,q,&[])["rows"].clone() }
    fn parent(db:&mut Database) {
        for ddl in [PARENT,CHILD] {exec(db,ddl,&[]);}
        exec(db,"INSERT INTO p VALUES (10,$1,$2),(20,$3,$2),(30,$2,$1),(40,$1,$3)",
            &[json!(A_ALT),json!(B),json!(C)]);
    }

    #[test]
    fn exact_tuple_not_split_cross_tenant_transposed_or_match_simple_null() {
        let mut db=Database::default();
        parent(&mut db);
        exec(&mut db,"INSERT INTO c VALUES (1,$1,$2),(2,$3,$2),(3,$2,$1),(4,$1,$3),(5,NULL,$2),(6,$1,NULL),(7,NULL,NULL)",
            &[json!(A_ALT),json!(B),json!(C)]);
        rejects(&mut db,"INSERT INTO c VALUES (8,$1,$1)",&[json!(A)],"composite foreign key");
        rejects(&mut db,"INSERT INTO c VALUES (8,$1,$2)",&[json!(C),json!(A)],"composite foreign key");
        rejects(&mut db,"UPDATE p SET item=$1 WHERE id=10",&[json!(A)],"composite foreign key");
        rejects(&mut db,"DROP TABLE p",&[],"composite foreign key");
        assert_eq!(exec(&mut db,"DELETE FROM p WHERE tenant=$1 AND item=$2",&[json!(A_ALT),json!(B)])["affected"],1);
        assert_eq!(rows(&mut db,"SELECT id,tenant,item FROM c ORDER BY id"),
            json!([[2,C,B],[3,B,A],[4,A,C],[5,null,B],[6,A,null],[7,null,null]]));
        assert_eq!(exec(&mut db,"DELETE FROM p WHERE id=10",&[])["affected"],0);
        db.check().unwrap();
    }

    fn diamond(db:&mut Database) {
        for ddl in [
            "CREATE TABLE r (id BIGINT PRIMARY KEY, a UUID NOT NULL, b UUID NOT NULL, UNIQUE(a,b))",
            "CREATE TABLE l (id BIGINT PRIMARY KEY, ra UUID, rb UUID, a UUID NOT NULL, b UUID NOT NULL, UNIQUE(a,b), FOREIGN KEY(ra,rb) REFERENCES r(a,b) ON DELETE CASCADE)",
            "CREATE TABLE s (id BIGINT PRIMARY KEY, ra UUID, rb UUID, FOREIGN KEY(ra,rb) REFERENCES r(a,b) ON DELETE CASCADE)",
            "CREATE TABLE leaf (id BIGINT PRIMARY KEY, la UUID, lb UUID, sid BIGINT REFERENCES s(id) ON DELETE CASCADE, kept_sid BIGINT REFERENCES s(id), FOREIGN KEY(la,lb) REFERENCES l(a,b) ON DELETE CASCADE)",
            "CREATE TABLE scalar_block (id BIGINT PRIMARY KEY, leaf_id BIGINT REFERENCES leaf(id))",
            "CREATE TABLE pair_block (id BIGINT PRIMARY KEY, la UUID, lb UUID, FOREIGN KEY(la,lb) REFERENCES l(a,b) ON DELETE NO ACTION)",
        ] { exec(db,ddl,&[]); }
        exec(db,"INSERT INTO r VALUES (10,$1,$2)",&[json!(A),json!(B)]);
        exec(db,"INSERT INTO l VALUES (20,$1,$2,$2,$3)",&[json!(A_ALT),json!(B),json!(C)]);
        exec(db,"INSERT INTO s VALUES (30,$1,$2)",&[json!(A),json!(B)]);
    }

    #[test]
    fn converging_diamond_deduplicates_before_both_no_action_checks() {
        let mut db=Database::default();
        diamond(&mut db);
        // 4,096 leaf rows reached by both branches. A planner which charges
        // each cascade path rather than each distinct row would exceed 8,192
        // once the root and intermediate nodes are counted.
        for begin in (1..=4096).step_by(128) {
            let values=(begin..=(begin+127).min(4096))
                .map(|i|format!("({i},'{B}','{C}',30,30)"))
                .collect::<Vec<_>>().join(",");
            exec(&mut db,&format!("INSERT INTO leaf VALUES {values}"),&[]);
        }
        exec(&mut db,"INSERT INTO scalar_block VALUES (1,4096)",&[]);
        exec(&mut db,"INSERT INTO pair_block VALUES (1,$1,$2)",&[json!(B),json!(C)]);
        rejects(&mut db,"DELETE FROM r WHERE id=10",&[],"foreign key from scalar_block");
        exec(&mut db,"DELETE FROM scalar_block",&[]);
        rejects(&mut db,"DELETE FROM r WHERE id=10",&[],"composite foreign key from pair_block");
        assert_eq!(rows(&mut db,"SELECT COUNT(*) FROM leaf"),json!([[4096]]));
        exec(&mut db,"DELETE FROM pair_block",&[]);
        assert_eq!(exec(&mut db,"DELETE FROM r WHERE id=10",&[])["affected"],1);
        for table in ["r","l","s","leaf"] {
            assert_eq!(rows(&mut db,&format!("SELECT COUNT(*) FROM {table}")),json!([[0]]));
        }
        db.check().unwrap();
    }

    #[test]
    fn composite_closure_row_bound_refuses_without_partial_deletes() {
        let mut db=Database::default();
        for ddl in [PARENT,CHILD] {exec(&mut db,ddl,&[]);}
        exec(&mut db,"INSERT INTO p VALUES (1,$1,$2)",&[json!(A),json!(B)]);
        for begin in (1..=8192).step_by(256) {
            let values=(begin..begin+256).map(|i|format!("({i},'{A}','{B}')")).collect::<Vec<_>>().join(",");
            exec(&mut db,&format!("INSERT INTO c VALUES {values}"),&[]);
        }
        rejects(&mut db,"DELETE FROM p WHERE id=1",&[],"FK cascade exceeds the row budget");
        assert_eq!(rows(&mut db,"SELECT COUNT(*) FROM c"),json!([[8192]]));
        assert_eq!(rows(&mut db,"SELECT id FROM p"),json!([[1]]));
        db.check().unwrap();
    }

    #[test]
    fn inherited_grammar_boundary_and_cold_cycle_checks_are_strict() {
        let mut db=Database::default();
        parent(&mut db);
        for q in [
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(item,tenant) ON DELETE CASCADE)",
            "CREATE TABLE bad (a UUID,b TEXT,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON DELETE CASCADE)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON DELETE SET NULL)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON UPDATE CASCADE)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON UPDATE SET NULL)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON DELETE CASCADE DEFERRABLE)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON DELETE CASCADE ON DELETE UPDATE NO ACTION)",
            "CREATE TABLE bad (a UUID,b UUID,FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON UPDATE NO ACTION ON UPDATE NO ACTION)",
            "CREATE TABLE bad (a UUID,b UUID,PRIMARY KEY(a,b))",
            "CREATE TABLE bad (a UUID,b UUID,c UUID,d UUID, FOREIGN KEY(a,b) REFERENCES p(tenant,item) ON DELETE CASCADE, FOREIGN KEY(c,d) REFERENCES p(tenant,item) ON DELETE CASCADE)",
        ] {
            let before=db.clone();
            assert!(run(&mut db,q,&[]).is_err(),"{q}");
            assert_eq!(db,before);
        }
        exec(&mut db,"CREATE TABLE r1 (id BIGINT PRIMARY KEY, r2 BIGINT)",&[]);
        exec(&mut db,"CREATE TABLE r2 (id BIGINT PRIMARY KEY, r1 BIGINT REFERENCES r1(id))",&[]);
        // Even a disconnected NO ACTION-only cycle must fail when an
        // otherwise valid composite CASCADE declaration is present.
        rejects(&mut db,"ALTER TABLE r1 ADD COLUMN loop BIGINT REFERENCES r2(id)",&[],"acyclic FK catalog");

        let valid=serde_json::to_value(&db).unwrap();
        assert_eq!(valid["tables"]["c"]["cols"][1]["reference"],
            json!({"uuid_pair_cascade":{"child_second":"item","parent":"p","columns":["tenant","item"]}}));
        let broken = |table:&str,slot:usize,to:&str| {
            let mut shape=valid.clone();
            shape["tables"][table]["cols"][slot]["reference"]=json!([to,"id"]);
            serde_json::from_value::<Database>(shape).unwrap()
        };
        let direct = broken("p",0,"c");
        let disconnected = broken("r1",1,"r2");
        for mut malformed in [direct,disconnected] {
            assert!(malformed.check().unwrap_err().contains("acyclic FK catalog"));
            rejects(&mut malformed,"DELETE FROM p WHERE id=10",&[],"acyclic FK catalog");
        }
        db.check().unwrap();
    }

    fn apply(e:&mut Engine,text:&str,params:&[V],session:Option<&str>) -> V {
        let mut request=json!({"type":"sql","sql":text,"params":params});
        if let Some(id)=session {request["tx"]=json!(id);}
        e.apply(e.applied_index()+1,&request).unwrap().unwrap_or_else(|err|panic!("{text}: {err}"))
    }
    fn durable(path:&Path) {
        let mut e=Engine::create_typed_lab(path).unwrap();
        for ddl in [PARENT,CHILD] {apply(&mut e,ddl,&[],None);}
        apply(&mut e,"INSERT INTO p VALUES (10,$1,$2),(20,$3,$2)",&[json!(A),json!(B),json!(C)],None);
        apply(&mut e,"INSERT INTO c VALUES (1,$1,$2),(2,$3,$2),(3,NULL,$2)",&[json!(A_ALT),json!(B),json!(C)],None);
        let in_session=Some("synthetic-cascade");
        apply(&mut e,"BEGIN",&[],in_session);
        apply(&mut e,"SAVEPOINT before_delete",&[],in_session);
        assert_eq!(apply(&mut e,"DELETE FROM p WHERE id=10",&[],in_session)["affected"],1);
        let read="SELECT id,tenant,item FROM c ORDER BY id";
        let retained=json!([[2,C,B],[3,null,B]]);
        let original=json!([[1,A,B],[2,C,B],[3,null,B]]);
        assert_eq!(apply(&mut e,read,&[],in_session)["rows"],retained);
        let outside=e.read_committed(&json!({"type":"sql","sql":read})).unwrap();
        assert_eq!(outside["rows"],original);
        apply(&mut e,"ROLLBACK TO before_delete",&[],in_session);
        assert_eq!(apply(&mut e,read,&[],in_session)["rows"],original);
        apply(&mut e,"DELETE FROM p WHERE id=10",&[],in_session);
        apply(&mut e,"COMMIT",&[],in_session);
        assert_eq!(e.stats()["incremental_sql"],false);
        let expected=e.export_snapshot().unwrap();
        drop(e);
        let e=Engine::open(path).unwrap();
        assert_eq!(e.export_snapshot().unwrap(),expected);
        assert_eq!(e.read_committed(&json!({"type":"sql","sql":read})).unwrap()["rows"],retained);
        assert_eq!(std::fs::read(path.join(MARK)).unwrap(),CASCADE_MAGIC);
    }
    #[test]
    fn native_savepoint_commit_cold_reopen_and_previous_pair_denial() {
        let d=tempfile::tempdir().unwrap();
        durable(&d.path().join("fresh-cascade"));
        let previous=d.path().join("previous-pair");
        std::fs::create_dir(&previous).unwrap();
        std::fs::write(previous.join(MARK),b"TITAN-TYPED-OFFLINE-UUID-PAIR-V1").unwrap();
        let before=extents(&previous);
        assert!(Engine::open(&previous).err().unwrap().to_string().contains("invalid TITAN offline typed SQL lab marker"));
        assert_eq!(extents(&previous),before);
    }
    #[test]
    #[ignore="explicit isolated warm/cold binary handoff uses a caller-owned disposable path"]
    fn pair_cascade_handoff_create_exact_scope() {
        let p=std::env::var_os("TITAN_UUID_PAIR_CASCADE_HANDOFF").expect("disposable fixture path");
        let p=Path::new(&p);
        assert!(!p.exists());
        durable(p);
    }
}

#[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
#[test]
fn previous_modes_reject_cascade_descriptor_and_marker() {
    let mut db=Database::default();
    run(&mut db,"CREATE TABLE p (a BIGINT PRIMARY KEY)",&[]).unwrap();
    let mut shape=serde_json::to_value(&db).unwrap();
    shape["tables"]["p"]["cols"][0]["reference"]=json!({
        "uuid_pair_cascade":{"child_second":"b","parent":"q","columns":["a","b"]}
    });
    assert!(serde_json::from_value::<Database>(shape).is_err());

    let d=tempfile::tempdir().unwrap();
    std::fs::write(d.path().join(MARK),CASCADE_MAGIC).unwrap();
    let before=extents(d.path());
    assert!(Engine::open(d.path()).is_err());
    assert_eq!(extents(d.path()),before);
}

#[cfg(not(feature = "convergence-uuid-composite-cascade-lab"))]
#[test]
#[ignore="explicit binary handoff verifies a caller-owned completed composite cascade fixture"]
fn pair_cascade_handoff_refuse_incompatible_binary() {
    let p=std::env::var_os("TITAN_UUID_PAIR_CASCADE_HANDOFF").expect("disposable fixture path");
    let p=Path::new(&p);
    let before=extents(p);
    assert!(before.len()>1 && before.iter().any(|(name,data)|name==MARK && data==CASCADE_MAGIC));
    let err=Engine::open(p).err().expect("older build must refuse");
    let expected=if cfg!(feature="convergence-typed-sql-lab") {"invalid TITAN offline typed SQL lab marker"}
        else {"marked offline typed SQL lab directory"};
    assert!(err.to_string().contains(expected),"{err}");
    assert_eq!(extents(p),before);
}
