//! Matched local microbench. Run this same source on the base and candidate.
//! Measures internals, NOT TCP, quorum or durable write throughput.
use serde_json::{json, Value};
use std::hint::black_box;
use std::time::Instant;
use titan::{
    sql::{is_read, permissions},
    tx::Engine,
};

fn profile(name: &str, iters: usize, mut f: impl FnMut()) {
    let mut samples = Vec::new();
    for i in 0..(32 + 3) {
        let start = Instant::now();
        for _ in 0..iters {
            f()
        }
        let ns = start.elapsed().as_nanos() as u64;
        if i >= 3 {
            samples.push(ns)
        }
    }
    println!(
        "{}",
        json!({"case":name,"iterations_per_sample":iters,"warmup_batches":3,"batch_ns":samples})
    );
}

fn main() {
    // At most 100k in this deliberately short latency probe.
    let rows = std::env::args()
        .nth(1)
        .map(|s| s.parse::<i64>().unwrap())
        .unwrap_or(10000);
    assert!((1000..=100_000).contains(&rows) && rows % 1000 == 0);
    let temp = tempfile::tempdir().unwrap();
    let mut db = Engine::open(temp.path()).unwrap();
    db.enable_incremental();
    let mut index = 0;
    let mut apply = |s: &str| {
        index += 1;
        db.apply(index, &json!({"type":"sql","sql":s}))
            .unwrap()
            .unwrap()
    };
    apply("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT)");
    let mut count = 0i64;
    let mut total = 0i64;
    for from in (0..rows).step_by(1000) {
        let values = (from..from + 1000)
            .map(|i| {
                let value = i % 127 - 63;
                if i % 7 == 0 {
                    format!("({i},NULL,'row{i}')")
                } else {
                    if value >= 13 {
                        count += 1;
                        total += value;
                    }
                    format!("({i},{value},'row{i}')")
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            apply(&format!("INSERT INTO ledger VALUES {values}"))["affected"],
            1000
        );
    }
    let sql = "SELECT amount, label FROM ledger WHERE id=$1";
    let points = (0..64)
        .map(|i| {
            let key = i * 419 % rows;
            let req = json!({"type":"sql","sql":sql,"params":[key]});
            let expected = json!([[
                if key % 7 == 0 {
                    Value::Null
                } else {
                    Value::from(key % 127 - 63)
                },
                format!("row{key}")
            ]]);
            assert_eq!(db.read_committed(&req).unwrap()["rows"], expected);
            req
        })
        .collect::<Vec<_>>();
    let point = db.read_committed(&points[0]).unwrap();
    let aggregate = json!({"type":"sql","sql":"SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount >= $1","params":[13]});
    let folded = db.read_committed(&aggregate).unwrap();
    assert_eq!(folded["rows"], json!([[count, total]]));
    println!(
        "{}",
        json!({"path":"Engine::read_committed in process, synthetic fixture, no network/quorum","rows":rows,"point":points[0],"last_point_plan":point["plan"],"aggregate":aggregate,"aggregate_plan":folded["plan"],"aggregate_expected":[count,total],"prepared_env":std::env::var("TITAN_PREPARED_READS").ok()})
    );
    let grants = permissions::Tables::from(["ledger".into()]);
    profile("sql_is_read", 64, || assert!(is_read(black_box(sql))));
    profile("reader_scope_check", 64, || {
        assert!(permissions::allows(black_box(sql), false, Some(&grants)))
    });
    profile("json_result_encoding", 64, || {
        black_box(serde_json::to_vec(black_box(&point)).unwrap());
    });
    let mut cursor = 0;
    profile("parameterized_indexed_read", 64, || {
        black_box(db.read_committed(black_box(&points[cursor])).unwrap());
        cursor = (cursor + 1) % points.len();
    });
    profile("filtered_count_sum", 1, || {
        assert_eq!(
            db.read_committed(black_box(&aggregate)).unwrap()["rows"],
            json!([[count, total]])
        )
    });
    println!(
        "{}",
        json!({"final_plan_cache":db.stats()["prepared_reads"]})
    );
}
