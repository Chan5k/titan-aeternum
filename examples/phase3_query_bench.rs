//! Matched local microbench. Run the same source with each engine revision.
use serde_json::{json, Value};
use std::time::Instant;
use titan::sql::{run, Database};

fn exec(db: &mut Database, s: &str) -> Value {
    run(db, s, &[]).unwrap()
}
fn main() {
    let mut db = Database::default();
    exec(
        &mut db,
        "CREATE TABLE small (id INT PRIMARY KEY, ref INT, flag INT)",
    );
    exec(
        &mut db,
        "CREATE TABLE big (id INT PRIMARY KEY, ticket INT UNIQUE, amount INT)",
    );
    for start in (0..100_000).step_by(1000) {
        let vs = (start..start + 1000)
            .map(|i| format!("({i},{},{})", 100_000 - i, i % 57))
            .collect::<Vec<_>>()
            .join(",");
        exec(&mut db, &format!("INSERT INTO big VALUES {vs}"));
        if start < 10_000 {
            let vs = (start..start + 1000)
                .map(|i| format!("({i},{},{})", i * 3 + 1, i % 10_000))
                .collect::<Vec<_>>()
                .join(",");
            exec(&mut db, &format!("INSERT INTO small VALUES {vs}"));
        }
    }
    db.check().unwrap();
    let mut results = Vec::new();
    for (name, sql, expected) in [
        (
            "pk_1",
            "SELECT b.amount FROM small s JOIN big b ON b.id=s.ref WHERE s.id=624",
            json!([[1873 % 57]]),
        ),
        (
            "unique_1",
            "SELECT b.amount FROM small s LEFT JOIN big b ON b.ticket=s.ref WHERE s.id=624",
            json!([[(100000 - 1873) % 57]]),
        ),
        (
            "selective_5",
            "SELECT COUNT(*) FROM small s JOIN big b ON s.ref=b.id WHERE s.flag<5",
            json!([[5]]),
        ),
        (
            "dense_10000",
            "SELECT COUNT(*) FROM small s JOIN big b ON s.ref=b.id WHERE s.flag>=0",
            json!([[10000]]),
        ),
    ] {
        let mut times = vec![];
        let mut plan = Value::Null;
        for i in 0..23 {
            let start = Instant::now();
            let out = exec(&mut db, sql);
            let ns = start.elapsed().as_nanos() as u64;
            assert_eq!(out["rows"], expected, "{name}");
            if i >= 2 {
                times.push(ns);
            }
            plan = out["plan"].clone();
        }
        let mut sorted = times.clone();
        sorted.sort_unstable();
        results.push(json!({"case":name,"sql":sql,"expected":expected,"last_plan":plan,"samples_ns":times,"median_ns":sorted[10],"p95_nearest_rank_ns":sorted[19]}));
    }
    println!("{}",serde_json::to_string_pretty(&json!({"backend":"in-process titan::sql::run","rows":[10000,100000],"warmups":2,"runs":21,"samples":results})).unwrap());
}
