use serde_json::{json, Value as V};
use std::path::Path;
use titan::tx::Engine;

pub struct Lab(Engine);

impl Lab {
    pub fn create(path: &Path) -> Self {
        Self(Engine::create_fk_lab(path).expect("create isolated offline engine"))
    }
    pub fn reopen(path: &Path) -> Self {
        Self(Engine::open(path).expect("cold reopen of offline engine"))
    }
    pub fn exec(&mut self, sql: &str, tx: Option<&str>) -> Result<V, String> {
        let i = self.0.applied_index() + 1;
        let mut cmd = json!({"type":"sql","sql":sql});
        if let Some(tx) = tx {
            cmd["tx"] = json!(tx);
        }
        self.0.apply(i, &cmd).expect("persist apply outcome")
    }
    pub fn query(&self, sql: &str) -> V {
        self.0.read_committed(&json!({"type":"sql","sql":sql})).expect("committed read")["rows"].clone()
    }
    pub fn ok(&mut self, sql: &str, tx: Option<&str>) -> V {
        self.exec(sql,tx).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    pub fn fixture(&mut self) {
        for sql in [
            "CREATE TABLE p (id BIGINT PRIMARY KEY)",
            "CREATE TABLE c (id BIGINT PRIMARY KEY, a BIGINT REFERENCES p(id) ON DELETE CASCADE, b BIGINT REFERENCES p(id) ON DELETE CASCADE, ordinary BIGINT REFERENCES p(id), code TEXT UNIQUE)",
            "CREATE TABLE g (id BIGINT PRIMARY KEY, child BIGINT, FOREIGN KEY (child) REFERENCES c(id) ON DELETE CASCADE)",
            "CREATE TABLE keep (id BIGINT PRIMARY KEY, grand BIGINT REFERENCES g(id))",
            "INSERT INTO p VALUES (1),(2),(3)",
            "INSERT INTO c VALUES (10,1,1,1,'released'),(11,2,NULL,2,'other'),(12,NULL,NULL,NULL,'null-fk'),(13,3,2,NULL,'second-path')",
            "INSERT INTO g VALUES (100,10),(101,11),(102,12),(103,13)",
            "INSERT INTO keep VALUES (900,100)",
        ] {
            self.ok(sql,None);
        }
    }
    pub fn snapshot(&self) -> V {
        json!({
            "parent":self.query("SELECT id FROM p ORDER BY id"),
            "child":self.query("SELECT id,a,b,ordinary,code FROM c ORDER BY id"),
            "grand":self.query("SELECT id,child FROM g ORDER BY id"),
            "keeper":self.query("SELECT id,grand FROM keep ORDER BY id"),
        })
    }
}

/// Fixed observed outcomes for the independent PostgreSQL comparator.
/// No ports, paths, credentials, data or commands are taken from the caller.
pub fn run_schedule(path: &Path) -> V {
    let mut lab = Lab::create(path);
    lab.fixture();
    let before=lab.snapshot();

    let reject=lab.exec("DELETE FROM p WHERE id=1",None).expect_err("retained keeper must block closure");
    assert!(reject.contains("foreign key from keep.grand"));
    let after_reject=lab.snapshot();
    assert_eq!(before,after_reject);

    lab.ok("BEGIN",Some("rollback_demo"));
    lab.ok("SAVEPOINT s",Some("rollback_demo"));
    let rollback_affected=lab.ok("DELETE FROM p WHERE id=2",Some("rollback_demo"))["affected"].clone();
    assert_eq!(rollback_affected,json!(1));
    let inside=lab.ok("SELECT id FROM c ORDER BY id",Some("rollback_demo"))["rows"].clone();
    assert_eq!(inside,json!([[10],[12]]));
    assert_eq!(before,lab.snapshot());
    lab.ok("ROLLBACK TO s",Some("rollback_demo"));
    let restored_in_session=lab.ok("SELECT id FROM c ORDER BY id",Some("rollback_demo"))["rows"].clone();
    assert_eq!(restored_in_session,json!([[10],[11],[12],[13]]));
    lab.ok("DELETE FROM p WHERE id=2",Some("rollback_demo"));
    lab.ok("ROLLBACK",Some("rollback_demo"));
    let after_rollback=lab.snapshot();
    assert_eq!(before,after_rollback);

    lab.ok("DELETE FROM keep WHERE id=900",None);
    lab.ok("BEGIN",Some("commit_demo"));
    let committed_affected=lab.ok("DELETE FROM p WHERE id<=2",Some("commit_demo"))["affected"].clone();
    assert_eq!(committed_affected,json!(2));
    lab.ok("COMMIT",Some("commit_demo"));
    let after_commit=lab.snapshot();
    assert_eq!(after_commit,json!({"parent":[[3]],"child":[[12,null,null,null,"null-fk"]],"grand":[[102,12]],"keeper":[]}));
    drop(lab);

    let mut lab=Lab::reopen(path);
    let after_reopen=lab.snapshot();
    assert_eq!(after_reopen,after_commit);
    // Refuse the equivalent key removal through UPDATE and refuse DDL.
    lab.ok("INSERT INTO c VALUES (20,3,NULL,3,'released')",None);
    lab.exec("UPDATE p SET id=4 WHERE id=3",None).expect_err("no cascade on update");
    lab.exec("DROP TABLE p",None).expect_err("no cascade on DDL");
    let after_reuse=lab.snapshot();
    assert_eq!(after_reuse["child"],json!([[12,null,null,null,"null-fk"],[20,3,null,3,"released"]]));
    json!({
        "before":before,"after_reject":after_reject,"rollback_affected":rollback_affected,
        "inside":inside,"restored_in_session":restored_in_session,"after_rollback":after_rollback,
        "committed_affected":committed_affected,"after_commit":after_commit,
        "after_reopen":after_reopen,"after_reuse":after_reuse,
    })
}
