//! Independent, directed regressions from the PostgreSQL 16 differential run.
use serde_json::{json, Value};
use titan::sql::{run, Database};

fn query(db: &mut Database, sql: &str) -> Value {
    run(db, sql, &[]).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn setup() -> Database {
    let mut db = Database::default();
    query(
        &mut db,
        "CREATE TABLE a (id BIGINT PRIMARY KEY, n BIGINT, tag TEXT UNIQUE)",
    );
    let rows = (-10..=10)
        .map(|i| format!("({i},{},'key{i}')", (i + 10) % 3))
        .collect::<Vec<_>>()
        .join(",");
    query(&mut db, &format!("INSERT INTO a VALUES {rows}"));
    db
}

#[test]
fn signed_min_literal_remainder_and_exact_aggregate() {
    let mut db = Database::default();
    query(
        &mut db,
        "CREATE TABLE t(id BIGINT PRIMARY KEY, n BIGINT DEFAULT -9223372036854775808)",
    );
    query(&mut db, "INSERT INTO t(id) VALUES(1)");
    query(&mut db, "INSERT INTO t VALUES(2,9223372036854775807)");
    assert_eq!(
        query(
            &mut db,
            "SELECT n,n % -1 FROM t WHERE n=-9223372036854775808"
        )["rows"],
        json!([[i64::MIN, 0]])
    );
    assert_eq!(
        query(&mut db, "SELECT AVG(n),SUM(n) FROM t")["rows"],
        json!([[-0.5, -1]])
    );
    // The true final SUM fits despite an out-of-range intermediate total.
    query(&mut db, "INSERT INTO t VALUES(0,-1)");
    assert_eq!(
        query(&mut db, "SELECT SUM(n) FROM t")["rows"],
        json!([[-2]])
    );
    for s in [
        "SELECT -9223372036854775808 / (-1)",
        "SELECT 9223372036854775808",
        "SELECT -9223372036854775809",
        "SELECT -(-9223372036854775808)",
        "SELECT SUM(n) FROM t WHERE id<2",
        "SELECT n % 0 FROM t",
        "UPDATE t SET n=n+1",
    ] {
        let before = db.clone();
        assert!(run(&mut db, s, &[]).is_err(), "{s}");
        assert_eq!(before, db);
    }
    assert_eq!(
        query(&mut db, "SELECT SUM(n),AVG(n) FROM t WHERE id=80")["rows"],
        json!([[null, null]])
    );
}

#[test]
fn null_windows_group_binding_and_distinct_ordering() {
    let mut db = setup();
    let expected = json!([[0, 7], [1, 7], [2, 7]]);
    for s in [
        "SELECT n,COUNT(*) FROM a GROUP BY 1 ORDER BY 1 LIMIT NULL OFFSET NULL",
        "SELECT n AS key,COUNT(*) FROM a GROUP BY key ORDER BY key",
        "SELECT n AS key,COUNT(*) FROM a GROUP BY key ORDER BY 1",
    ] {
        assert_eq!(query(&mut db, s)["rows"], expected, "{s}");
    }
    assert_eq!(
        run(
            &mut db,
            "SELECT id FROM a ORDER BY id DESC LIMIT $1 OFFSET $2",
            &[Value::Null, json!(19)]
        )
        .unwrap()["rows"],
        json!([[-9], [-10]])
    );
    for s in [
        "SELECT DISTINCT n FROM a ORDER BY id",
        "SELECT COUNT(*) AS c FROM a GROUP BY c",
        "SELECT COUNT(*) FROM a GROUP BY 1",
        "SELECT n,COUNT(*) FROM a GROUP BY 0",
        "SELECT n,COUNT(*) FROM a GROUP BY 3",
        "SELECT id AS n,COUNT(*) FROM a GROUP BY n",
        "SELECT id FROM a ORDER BY -1",
    ] {
        assert!(run(&mut db, s, &[]).is_err(), "{s}");
    }
    assert_eq!(
        query(&mut db, "SELECT DISTINCT n FROM a ORDER BY n LIMIT 2")["rows"],
        json!([[0], [1]])
    );
}

#[test]
fn reversed_and_intersecting_bounds_do_not_escape_or_panic() {
    let mut db = setup();
    for (s, operator, expected) in [
        ("SELECT id FROM a WHERE -8=id", "Primary Key Index Scan", -8),
        ("SELECT id FROM a WHERE 'key3'=tag", "Unique Index Scan", 3),
    ] {
        let result = query(&mut db, s);
        assert!(result["plan"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["operator"] == operator));
        assert_eq!(result["rows"], json!([[expected]]));
    }
    for (s, expected) in [
        (
            "id>=-4 AND -2<id AND id<=1 AND 4>id",
            json!([[-1], [0], [1]]),
        ),
        ("1>=id AND 1<=id", json!([[1]])),
        ("id>0 AND id<0", json!([])),
        ("id>1 AND id<=1", json!([])),
        ("id>=1 AND id<1", json!([])),
        ("id>-1 AND id<-6", json!([])),
        ("id>=1 AND id<2 AND id>1", json!([])),
        ("id>=1 AND id>1 AND id<2", json!([])),
    ] {
        let sql = format!("SELECT id FROM a WHERE {s} ORDER BY id");
        assert_eq!(query(&mut db, &sql)["rows"], expected, "{sql}");
    }
    assert_eq!(
        query(&mut db, "UPDATE a SET n=90 WHERE id>=9 AND 10>=id")["affected"],
        2
    );
    assert_eq!(
        query(&mut db, "DELETE FROM a WHERE id>5 AND id<5")["affected"],
        0
    );
    db.check().unwrap();
}

#[test]
fn ordered_index_window_counts_accepted_rows_and_preserves_other_plans() {
    let mut db = setup();
    let r = query(
        &mut db,
        "SELECT id FROM a WHERE n=0 ORDER BY id DESC LIMIT 3 OFFSET 1",
    );
    assert_eq!(r["rows"], json!([[5], [2], [-1]]));
    let nodes = r["plan"].as_array().unwrap();
    assert!(!nodes.iter().any(|v| v["operator"] == "Sort"));
    assert!(nodes
        .iter()
        .any(|v| v["actual_rows"] == 4 && v["detail"].as_str().unwrap().contains("PK DESC")));
    assert_eq!(
        query(&mut db, "SELECT n FROM a ORDER BY id LIMIT 0 OFFSET 3")["rows"],
        json!([])
    );
    let sorted = query(&mut db, "SELECT id,n FROM a ORDER BY n,id DESC LIMIT 2");
    assert_eq!(sorted["rows"], json!([[8, 0], [5, 0]]));
    assert!(sorted["plan"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["operator"] == "Sort"));
    assert_eq!(
        query(
            &mut db,
            "SELECT l.id,r.id FROM a l JOIN a r ON l.id=r.id ORDER BY l.id DESC LIMIT 2"
        )["rows"],
        json!([[10, 10], [9, 9]])
    );
}
