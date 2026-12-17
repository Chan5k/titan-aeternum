use serde_json::{json, Value as V};
use std::path::Path;
use titan::tx::Engine;

pub const A:&str="01234567-89ab-cdef-0123-456789abcdef";
pub const A_ALT:&str="{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}";
pub const B:&str="81234567-89ab-cdef-0123-456789abcdef";
pub const C:&str="ffffffff-ffff-ffff-ffff-ffffffffffff";
pub const ABSENT:&str="ffffffff-ffff-ffff-ffff-fffffffffffe";
pub const U1:&str="00000000-0000-0000-0000-000000000001";
pub const U2:&str="00000000-0000-0000-0000-000000000002";
pub const U3:&str="00000000-0000-0000-0000-000000000003";
pub const U4:&str="00000000-0000-0000-0000-000000000004";
pub const U5:&str="00000000-0000-0000-0000-000000000005";
pub const AMT:&str="99999999999999999999999999.999999999999";
pub const BIG:&str="9007199254740993.000000000001";
pub const NEG:&str="-9007199254740993.000000000003";

pub struct Lab(pub Engine);

impl Lab {
    fn exec(&mut self, sql:&str, params:&[V], tx:Option<&str>) -> Result<V,String> {
        let mut req=json!({"type":"sql","sql":sql,"params":params});
        if let Some(tx)=tx { req["tx"]=json!(tx); }
        self.0.apply(self.0.applied_index()+1,&req).expect("persist apply")
    }
    fn ok(&mut self, sql:&str, params:&[V], tx:Option<&str>) -> V {
        self.exec(sql,params,tx).unwrap_or_else(|e|panic!("{sql}: {e}"))
    }
    fn rows(&self, sql:&str) -> V {
        self.0.read_committed(&json!({"type":"sql","sql":sql})).expect("committed read")["rows"].clone()
    }
    fn data(&self) -> V {
        json!({
            "parent":self.rows("SELECT id,memo FROM p ORDER BY id"),
            "child":self.rows("SELECT id,a,b,ordinary,credit,receipt FROM c ORDER BY id"),
            "grand":self.rows("SELECT id,child FROM g ORDER BY id"),
            "keeper":self.rows("SELECT id,grand FROM keep ORDER BY id"),
        })
    }
}

pub fn run_schedule(path:&Path) -> V {
    let mut lab=Lab(Engine::create_typed_lab(path).unwrap());
    for ddl in [
        "CREATE TABLE p (id UUID PRIMARY KEY, memo TEXT NOT NULL)",
        "CREATE TABLE c (id UUID PRIMARY KEY, a UUID REFERENCES p(id) ON DELETE CASCADE, b UUID REFERENCES p(id) ON DELETE CASCADE, ordinary UUID REFERENCES p(id), credit NUMERIC(38,12), receipt UUID UNIQUE)",
        "CREATE TABLE g (id UUID PRIMARY KEY, child UUID, FOREIGN KEY (child) REFERENCES c(id) ON DELETE CASCADE)",
        "CREATE TABLE keep (id BIGINT PRIMARY KEY, grand UUID REFERENCES g(id))",
    ] { lab.ok(ddl,&[],None); }
    // Binding fails before access planning even if the table has no rows.
    assert!(lab.exec("DELETE FROM p WHERE id=$1",&[json!("not-a-uuid")],None).is_err());
    lab.ok("INSERT INTO p VALUES ($1,'a'),($2,'b'),($3,'c')",&[json!(A_ALT),json!(B),json!(C)],None);
    lab.ok("INSERT INTO c VALUES ($1,$5,$5,$5,DECIMAL($9),$5),($2,$6,NULL,$6,DECIMAL($10),$6),($3,NULL,NULL,NULL,DECIMAL($8),NULL),($4,$7,$6,NULL,NULL,NULL)",
           &[json!(U1),json!(U2),json!(U3),json!(U4),json!(A_ALT),json!(B),json!(C),json!(AMT),json!(BIG),json!(NEG)],None);
    lab.ok("INSERT INTO g VALUES ($1,$1),($2,$2),($3,$3),($4,$4)",&[json!(U1),json!(U2),json!(U3),json!(U4)],None);
    lab.ok("INSERT INTO keep VALUES (900,$1)",&[json!(U1)],None);
    let before=lab.data();

    let r=lab.exec("DELETE FROM p WHERE id=$1",&[json!(A_ALT)],None).unwrap_err();
    assert!(r.contains("foreign key from keep.grand"),"{r}");
    for (q,p) in [
        ("DELETE FROM p WHERE id=$1",vec![json!(7)]),
        ("DELETE FROM p WHERE id=$1",vec![json!({"$uuid":"0123456789abcdef0123456789abcdef"})]),
        ("DELETE FROM p WHERE id=memo",vec![]),
        ("DELETE FROM p WHERE id=DECIMAL('1')",vec![]),
    ] { assert!(lab.exec(q,&p,None).is_err(),"{q}"); }
    let null_count=lab.ok("DELETE FROM p WHERE id=$1",&[V::Null],None)["affected"].clone();
    assert_eq!(null_count,0);
    assert_eq!(lab.ok("DELETE FROM p WHERE id=$1",&[json!(ABSENT)],None)["affected"],0);
    let after_reject=lab.data();
    assert_eq!(before,after_reject);

    let roll=Some("roll");
    lab.ok("BEGIN",&[],roll);
    lab.ok("SAVEPOINT s",&[],roll);
    let n=lab.ok("DELETE FROM p WHERE $1=id",&[json!(B)],roll)["affected"].clone();
    assert_eq!(n,1);
    let inside=lab.ok("SELECT id,credit FROM c ORDER BY id",&[],roll)["rows"].clone();
    assert_eq!(inside,json!([[U1,BIG],[U3,AMT]]));
    assert_eq!(lab.data(),before);
    lab.ok("ROLLBACK TO s",&[],roll);
    let restored=lab.ok("SELECT id,credit FROM c ORDER BY id",&[],roll)["rows"].clone();
    assert_eq!(restored,json!([[U1,BIG],[U2,NEG],[U3,AMT],[U4,null]]));
    lab.ok("DELETE FROM p WHERE id=$1",&[json!(B)],roll);
    lab.ok("ROLLBACK",&[],roll);
    let after_rollback=lab.data();
    assert_eq!(before,after_rollback);

    lab.ok("DELETE FROM keep WHERE id=900",&[],None);
    let scope=Some("commit");
    lab.ok("BEGIN",&[],scope);
    let committed=lab.ok("DELETE FROM p WHERE id <= $1",&[json!(B)],scope)["affected"].clone();
    assert_eq!(committed,2);
    lab.ok("COMMIT",&[],scope);
    let after_commit=lab.data();
    assert_eq!(after_commit,json!({"parent":[[C,"c"]],
           "child":[[U3,null,null,null,AMT,null]],"grand":[[U3,U3]],"keeper":[]}));
    assert_eq!(lab.0.stats()["incremental_sql"],false);
    let exactly=lab.0.export_snapshot().unwrap();
    drop(lab);

    let mut lab=Lab(Engine::open(path).unwrap());
    assert_eq!(lab.0.export_snapshot().unwrap(),exactly);
    let after_reopen=lab.data();
    assert_eq!(after_reopen,after_commit);
    // Reuse a deleted key from the released UUID secondary index.
    lab.ok("INSERT INTO c VALUES ($1,$2,NULL,$2,DECIMAL($3),$4)",&[json!(U5),json!(C),json!(NEG),json!(A_ALT)],None);
    let index=lab.0.read_committed(&json!({"type":"sql","sql":"SELECT id,credit FROM c WHERE receipt=$1","params":[A]})).unwrap();
    assert_eq!(index["rows"],json!([[U5,NEG]]));
    assert!(index["plan"].as_array().unwrap().iter().any(|r|r["operator"].as_str().unwrap_or("").contains("Index")));
    assert!(lab.exec("UPDATE p SET id=$1 WHERE id=$2",&[json!(B),json!(C)],None).is_err());
    assert!(lab.exec("DROP TABLE p",&[],None).is_err());
    let after_reuse=lab.data();
    json!({"before":before,"after_reject":after_reject,"null_affected":null_count,
      "rollback_affected":n,"inside":inside,"restored_in_session":restored,"after_rollback":after_rollback,
      "committed_affected":committed,"after_commit":after_commit,"after_reopen":after_reopen,"after_reuse":after_reuse,
      "index_reuse":index["rows"]})
}
