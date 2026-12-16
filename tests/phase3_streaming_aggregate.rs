//! Scalar aggregate regression checks through TITAN's public SQL API.
use serde_json::{json, Value};
use titan::sql::{run, Database};

fn query(db: &mut Database, sql: &str) -> Value {
    run(db, sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn db() -> Database {
    let mut db = Database::default();
    query(
        &mut db,
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT, tax REAL)",
    );
    db
}

const QUERY: &str = "SELECT COUNT(*) AS all_rows, COUNT(l.amount) AS present, SUM(l.amount) AS total, COUNT(label), SUM(amount) FROM ledger l";

#[test]
fn empty_null_zero_aliases_and_snapshot_isolation() {
    let mut db = db();
    let empty = query(&mut db, QUERY);
    assert_eq!(
        empty["columns"],
        json!(["all_rows", "present", "total", "count", "sum"])
    );
    assert_eq!(empty["rows"], json!([[0, 0, null, 0, null]]));
    assert_eq!(empty["plan"][0]["operator"], "Streaming Aggregate");
    assert_eq!(empty["plan"][1]["actual_rows"], 0);
    query(&mut db, "INSERT INTO ledger VALUES (1,NULL,'a',1.0)");
    let mut old = db.clone();
    query(
        &mut db,
        "INSERT INTO ledger VALUES (2,7,'',NULL),(3,-7,NULL,NULL)",
    );
    assert_eq!(
        query(&mut old, QUERY)["rows"],
        json!([[1, 0, null, 1, null]])
    );
    assert_eq!(query(&mut db, QUERY)["rows"], json!([[3, 2, 0, 2, 0]]));
    query(&mut db, "UPDATE ledger SET amount=8 WHERE id=2");
    query(&mut db, "DELETE FROM ledger WHERE id=3");
    assert_eq!(query(&mut db, QUERY)["rows"], json!([[2, 1, 8, 2, 8]]));
    for bad in [
        "SELECT count(*),sum(l.missing) FROM ledger l",
        "SELECT count(*),amount FROM ledger",
        "SELECT count(*),sum(count(*)) FROM ledger",
    ] {
        assert!(run(&mut db, bad, &[]).is_err(), "{bad}");
    }
}

#[test]
fn exact_integer_cancellation_and_explain_never_evaluates_overflow() {
    for (edge, delta) in [(i64::MAX, 1), (i64::MIN, -1)] {
        let mut db = db();
        query(
            &mut db,
            &format!("INSERT INTO ledger(id,amount) VALUES (1,{edge}),(2,{delta})"),
        );
        let dry = query(&mut db, &format!("EXPLAIN {QUERY}"));
        assert_eq!(dry["rows"], json!([]));
        assert_eq!(dry["plan"][0]["operator"], "Streaming Aggregate");
        assert_eq!(dry["plan"][1]["operator"], "Sequential Scan");
        for node in dry["plan"].as_array().unwrap() {
            assert!(node["actual_rows"].is_null() && node["elapsed_us"].is_null());
        }
        for sql in [
            QUERY.to_owned(),
            format!("EXPLAIN ANALYZE {QUERY}"),
            format!("{QUERY} WHERE true"),
        ] {
            assert_eq!(run(&mut db, &sql, &[]).unwrap_err(), "integer overflow");
        }
        query(
            &mut db,
            &format!("INSERT INTO ledger(id,amount) VALUES (3,{})", -delta),
        );
        assert_eq!(
            query(&mut db, QUERY)["rows"],
            json!([[3, 3, edge, 0, edge]])
        );
        let measured = query(&mut db, &format!("EXPLAIN ANALYZE {QUERY}"));
        assert_eq!(measured["rows"], json!([]));
        assert_eq!(measured["plan"][0]["actual_rows"], 1);
        assert_eq!(measured["plan"][1]["actual_rows"], 3);
        assert_eq!(measured["plan"][1]["parent"], 0);
        for node in measured["plan"].as_array().unwrap() {
            assert!(node["elapsed_us"].is_u64());
        }
    }
}

#[test]
fn guards_preserve_relational_operators() {
    let mut db = db();
    query(
        &mut db,
        "INSERT INTO ledger VALUES (1,8,'a',0.25),(2,NULL,'b',NULL)",
    );
    for (sql, rows) in [
        (
            "SELECT count(*),sum(amount) FROM ledger WHERE id=2",
            json!([[1, null]]),
        ),
        (
            "SELECT count(*),sum(amount) FROM ledger GROUP BY id",
            json!([[1, 8], [1, null]]),
        ),
        (
            "SELECT count(*),sum(amount) FROM ledger HAVING count(*)>2",
            json!([]),
        ),
        (
            "SELECT DISTINCT count(*),sum(amount) FROM ledger",
            json!([[2, 8]]),
        ),
        (
            "SELECT count(*),sum(amount) FROM ledger ORDER BY 1",
            json!([[2, 8]]),
        ),
        ("SELECT count(*),sum(amount) FROM ledger LIMIT 0", json!([])),
        (
            "SELECT count(*),sum(amount) FROM ledger OFFSET 1",
            json!([]),
        ),
        (
            "SELECT count(*),sum(amount) FROM (SELECT * FROM ledger) l",
            json!([[2, 8]]),
        ),
        (
            "WITH s AS (SELECT * FROM ledger) SELECT count(*),sum(amount) FROM s",
            json!([[2, 8]]),
        ),
        (
            "SELECT count(*),sum(l.amount) FROM ledger l JOIN ledger r ON l.id=r.id",
            json!([[2, 8]]),
        ),
        ("SELECT count(*),sum(tax) FROM ledger", json!([[2, 0.25]])),
        ("SELECT count(*),sum(amount+1) FROM ledger", json!([[2, 9]])),
        ("SELECT count(*),max(amount) FROM ledger", json!([[2, 8]])),
    ] {
        let result = query(&mut db, sql);
        assert_eq!(result["rows"], rows, "{sql}");
        assert!(
            result["plan"]
                .as_array()
                .unwrap()
                .iter()
                .all(|n| n["operator"] != "Streaming Aggregate"),
            "{sql}"
        );
    }
}

#[test]
fn compare_fused_with_general_path_and_independent_totals() {
    let mut db = db();
    let mut total = 0i64;
    let mut count = 0;
    for batch in 0..16 {
        let entries = (batch * 128..(batch + 1) * 128)
            .map(|id| {
                let item = if id % 7 == 0 {
                    "NULL".to_owned()
                } else {
                    let x = (id * 419) % 311 - 155;
                    count += 1;
                    total += x;
                    x.to_string()
                };
                format!("({id},{item})")
            })
            .collect::<Vec<_>>()
            .join(",");
        query(
            &mut db,
            &format!("INSERT INTO ledger(id,amount) VALUES {entries}"),
        );
        let streaming = query(&mut db, QUERY);
        let reference = query(&mut db, &format!("{QUERY} WHERE true"));
        assert_eq!(
            streaming["rows"],
            json!([[(batch + 1) * 128, count, total, 0, total]])
        );
        assert_eq!(streaming["rows"], reference["rows"]);
        assert_eq!(streaming["columns"], reference["columns"]);
        assert_eq!(reference["plan"][0]["operator"], "Hash Aggregate");
    }
    for (expr, value) in [
        ("count(*)", 2048),
        ("count(amount)", count),
        ("sum(amount)", total),
    ] {
        let result = query(&mut db, &format!("SELECT {expr} FROM ledger"));
        assert_eq!(result["plan"][0]["operator"], "Streaming Aggregate");
        assert_eq!(result["rows"], json!([[value]]));
    }
}

// Exercise the cap itself with a wide schema and ~400 MiB transient memory,
// without requiring a ten-million-row checkpoint in every short CI run.
#[test]
#[ignore = "manual: allocates over 192 MiB for the reference materializing scan"]
fn real_scan_cap_is_still_enforced_and_streaming_bypasses_materialization() {
    let mut db = Database::default();
    let cols = (0..254)
        .map(|i| format!("c{i} INT"))
        .collect::<Vec<_>>()
        .join(",");
    query(
        &mut db,
        &format!("CREATE TABLE wide(id INT PRIMARY KEY, amount INT, {cols})"),
    );
    for b in 0..25 {
        let rows = (b * 1000..(b + 1) * 1000)
            .map(|i| format!("({i},{i})"))
            .collect::<Vec<_>>()
            .join(",");
        query(
            &mut db,
            &format!("INSERT INTO wide (id,amount) VALUES {rows}"),
        );
    }
    let sql = "SELECT count(*),sum(amount) FROM wide";
    assert_eq!(
        run(&mut db, &format!("{sql} WHERE true"), &[]).unwrap_err(),
        "scan materialization exceeds 192 MiB"
    );
    let result = query(&mut db, sql);
    assert_eq!(result["rows"], json!([[25000, 312487500]]));
    assert_eq!(result["plan"][1]["actual_rows"], 25000);
}
