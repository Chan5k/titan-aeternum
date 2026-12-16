//! JSON-lines adapter to the actual SQL engine. No PostgreSQL dependencies.
//! A fresh process always starts with a fresh TITAN snapshot.
use serde_json::{json, Value};
use std::io::{self, BufRead};
use std::time::Instant;
use titan::sql::{run, Database};

fn main() {
    let mut db = Database::default();
    for line in io::stdin().lock().lines() {
        let req: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let sql = req["sql"].as_str().unwrap();
        let repeats = req["repeat"].as_u64().unwrap_or(1);
        let mut times = Vec::new();
        let mut result = Value::Null;
        for _ in 0..repeats {
            let start = Instant::now();
            let ans = run(&mut db, sql, &[]);
            times.push(start.elapsed().as_nanos());
            result = match ans {
                Ok(value) => value,
                Err(msg) => json!({"error":msg}),
            };
        }
        if repeats > 1 {
            result["samples_ns"] = json!(times);
        } else {
            result.as_object_mut().unwrap().remove("plan");
        }
        println!("{result}");
    }
    db.check().expect("final TITAN SQL catalog audit failed");
}
