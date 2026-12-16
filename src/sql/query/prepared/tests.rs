use super::*;

const POINT: &str = "SELECT amount, label FROM ledger WHERE id=$1";
const FOLD: &str = "SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount >= $1";

fn exec(db: &mut Database, text: &str) {
    run(db, text, &[]).unwrap_or_else(|e| panic!("{text}: {e}"));
}

fn ledger() -> Database {
    let mut db = Database::default();
    exec(&mut db,"CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT UNIQUE, val REAL UNIQUE, flag BOOL UNIQUE)");
    db
}

// Compare the wire value bytes, not just JSON PartialEq (+0.0 vs -0.0).
// The physical operator names, timing, work estimates and scan strategies
// are intentionally different. SQL errors must still match exactly.
fn compare(c: &ReadPlans, db: &Database, text: &str, params: &[V]) -> R<V> {
    let semantic = |result: &R<V>| {
        result
            .as_ref()
            .map(|r| {
                let mut r = r.clone();
                let _ = r.as_object_mut().unwrap().remove("plan");
                serde_json::to_vec(&r).unwrap()
            })
            .map_err(Clone::clone)
    };
    let interpreted = run(&mut db.clone(), text, params);
    let prepared = c.read(db, text, params);
    assert_eq!(
        semantic(&prepared),
        semantic(&interpreted),
        "{text}; {params:?}"
    );
    prepared
}

#[test]
fn equality_supports_all_key_types_duplicate_outputs_and_signed_zero() {
    let mut d = ledger();
    run(&mut d,"INSERT INTO ledger VALUES (1,NULL,'α',?,true),(2,9,'other',3.5,false),(3,7,NULL,NULL,NULL)",&[json!(-0.0)]).unwrap();
    let cache = ReadPlans::default();
    for (col, first, second) in [
        ("id", json!(1), json!(2)),
        ("label", json!("α"), json!("other")),
        ("val", json!(-0.0), json!(3.5)),
        ("flag", json!(true), json!(false)),
    ] {
        let text = format!(
            "SELECT l.id, l.amount AS v, label, label, val FROM ledger l WHERE l.{col} = ?;"
        );
        for (x, id) in [(first, 1), (second, 2)] {
            let r = compare(&cache, &d, &text, &[x]).unwrap();
            assert_eq!(r["rows"][0][0], id);
            if id == 1 {
                assert!(r["rows"][0][4].as_f64().unwrap().is_sign_negative());
            }
        }
    }
    let r = compare(
        &cache,
        &d,
        "SELECT val FROM ledger WHERE val=?",
        &[json!(0.0)],
    )
    .unwrap();
    assert!(r["rows"][0][0].as_f64().unwrap().is_sign_negative());
    for id in [0, -1, i64::MAX, i64::MIN] {
        assert_eq!(
            compare(&cache, &d, POINT, &[json!(id)]).unwrap()["rows"],
            json!([])
        );
    }
    assert_eq!(cache.stats()["indexed"], 13);
    assert_eq!(cache.stats()["hits"], 7);
}

#[test]
fn mismatched_params_unsupported_relations_and_explain_fall_back_exactly() {
    let mut d = ledger();
    exec(&mut d, "INSERT INTO ledger VALUES (1,9,'x',9.5,true)");
    let c = ReadPlans::default();
    compare(&c, &d, POINT, &[json!(1)]).unwrap();
    for params in [
        vec![V::Null],
        vec![json!(1.0)],
        vec![json!(true)],
        vec![json!("1")],
        vec![json!(u64::MAX)],
        vec![json!({"bad":"object"})],
        vec![json!([1])],
        vec![],
        vec![json!(1), json!(2)],
        vec![json!(-0.0)],
    ] {
        let _ = compare(&c, &d, POINT, &params);
    }
    // serde_json cannot represent a non-finite REAL; never coerce NULL to 0.
    assert!(serde_json::Number::from_f64(f64::INFINITY).is_none());
    assert!(serde_json::Number::from_f64(f64::NAN).is_none());
    for text in [
        "SELECT id FROM ledger WHERE val=?",
        "SELECT missing FROM ledger WHERE id=?",
        "SELECT * FROM ledger WHERE id=?",
        "SELECT l.id FROM ledger l JOIN ledger k ON l.id=k.id WHERE l.id=?",
        "SELECT id FROM ledger WHERE id=? ORDER BY id",
        "SELECT id FROM ledger WHERE id=? LIMIT 0",
        "SELECT id FROM ledger WHERE id=? OFFSET 1",
        "SELECT DISTINCT id FROM ledger WHERE id=?",
        "SELECT id FROM ledger WHERE id=? AND amount=0",
        "SELECT id FROM ledger WHERE id=$2",
        "SELECT id FROM ledger WHERE id=?; SELECT 2",
        "SELECT id FROM ledger WHERE id=? /* secret */",
        "SELECT 'x' FROM ledger WHERE id=?",
        "SELECT id/0 FROM ledger WHERE id=?",
        "SELECT COUNT(*), SUM(amount+1) FROM ledger WHERE amount>=?",
        "SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount>=? GROUP BY amount",
        "SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount>=? HAVING COUNT(*)>1",
        "SELECT COUNT(*), SUM(id) FROM ledger WHERE id>=?",
        "SELECT COUNT(*), SUM(amount) FROM ledger WHERE id>=?",
        "SELECT COUNT(*), SUM(val) FROM ledger WHERE val>=?",
        "EXPLAIN SELECT id FROM ledger WHERE id=?",
        "EXPLAIN ANALYZE SELECT amount, label FROM ledger WHERE id=$1",
        "WITH ledger AS (SELECT 2 AS id) SELECT id FROM ledger WHERE id=?",
    ] {
        let _ = compare(&c, &d, text, &[json!(1)]);
    }
    assert_eq!(c.stats()["resident"], 1);
    assert_eq!(c.stats()["indexed"], 1);
    assert_eq!(c.stats()["aggregates"], 0);
    assert_eq!(c.stats()["invalidated"], 0);
    assert!(c.read(&d, "DROP TABLE ledger", &[]).is_err());
    compare(&c, &d, POINT, &[json!(1)]).unwrap();
    assert_eq!(c.stats()["hits"], 1);
}

#[test]
fn schema_and_index_rebinds_never_pin_rows_or_alias_other_databases() {
    let mut d = ledger();
    exec(
        &mut d,
        "INSERT INTO ledger(id, amount, label) VALUES (9,3,'old')",
    );
    let old = d.clone();
    let c = ReadPlans::default();
    compare(&c, &d, POINT, &[json!(9)]).unwrap();
    exec(&mut d, "UPDATE ledger SET amount=55 WHERE id=9");
    for (db, val) in [(&d, 55), (&old, 3)] {
        assert_eq!(
            compare(&c, db, POINT, &[json!(9)]).unwrap()["rows"][0][0],
            val
        );
        assert_eq!(Arc::strong_count(&db.tables["ledger"]), 1);
    }
    exec(&mut d, "DROP TABLE ledger");
    exec(
        &mut d,
        "CREATE TABLE ledger (amount TEXT, label TEXT, id INTEGER UNIQUE)",
    );
    exec(&mut d, "INSERT INTO ledger VALUES ('value','new',9)");
    let r = compare(&c, &d, POINT, &[json!(9)]).unwrap();
    assert_eq!(r["plan"][1]["operator"], "Unique Index Scan");
    exec(&mut d, "DROP TABLE ledger");
    exec(
        &mut d,
        "CREATE TABLE ledger (amount TEXT, label TEXT, id INTEGER)",
    );
    exec(
        &mut d,
        "INSERT INTO ledger VALUES ('a','new',9),('b','new',9)",
    );
    assert_eq!(
        compare(&c, &d, POINT, &[json!(9)]).unwrap()["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(c.stats()["invalidated"], 2);
    assert_eq!(c.stats()["resident"], 0);
    let _ = compare(&c, &old, POINT, &[json!(9)]).unwrap();
    exec(&mut d, "DROP TABLE ledger");
    assert_eq!(
        compare(&c, &d, POINT, &[json!(9)]).unwrap_err(),
        "unknown table ledger"
    );
    assert_eq!(c.stats()["invalidated"], 3);
}

#[test]
fn count_sum_reference_at_tail_boundaries_nulls_overflow_and_cancellation() {
    let c = ReadPlans::default();
    let mut d = ledger();
    for n in 0..=194 {
        if n > 0 {
            let value = if n % 11 == 0 || (65..=128).contains(&n) {
                "NULL".to_string()
            } else {
                ((n * 983) % 131 - 65).to_string()
            };
            exec(
                &mut d,
                &format!("INSERT INTO ledger(id,amount) VALUES ({n},{value})"),
            );
        }
        for each in [i64::MIN, -3, 19, i64::MAX] {
            compare(&c, &d, FOLD, &[json!(each)]).unwrap();
        }
    }
    for k in [
        json!(4.0),
        json!(1.2),
        json!(true),
        json!(-0.0),
        json!(null),
        json!("42"),
    ] {
        let _ = compare(&c, &d, FOLD, &[k]);
    }
    assert_eq!(c.stats()["aggregates"], 195 * 4);
    for (edge, extra) in [(i64::MAX, 1), (i64::MIN, -1)] {
        let mut d = ledger();
        exec(
            &mut d,
            &format!("INSERT INTO ledger(id,amount) VALUES (1,{edge}),(2,{extra})"),
        );
        assert_eq!(
            compare(&c, &d, FOLD, &[json!(i64::MIN)]).unwrap_err(),
            "integer overflow"
        );
        exec(
            &mut d,
            &format!("INSERT INTO ledger(id,amount) VALUES (3,{})", -extra),
        );
        let result = compare(&c, &d, FOLD, &[json!(i64::MIN)]).unwrap();
        assert_eq!(result["rows"], json!([[3, edge]]));
        assert_eq!(result["plan"][0]["operator"], "Batch Aggregate");
    }
}

#[test]
fn cache_budget_and_contention_are_not_sql_errors() {
    let d = ledger();
    let c = ReadPlans::default();
    for i in 0..CAPACITY + 3 {
        compare(
            &c,
            &d,
            &format!("SELECT amount AS result{i} FROM ledger WHERE id=?"),
            &[json!(1)],
        )
        .unwrap();
    }
    assert_eq!(c.stats()["resident"], CAPACITY);
    assert_eq!(c.stats()["evicted"], 3);
    let long = format!("{POINT}{}", " ".repeat(MAX_TEMPLATE));
    compare(&c, &d, &long, &[json!(2)]).unwrap();
    assert_eq!(c.stats()["evicted"], 3);
    let _guard = c.0.lock().unwrap();
    assert_eq!(c.stats(), json!({"available":false}));
    let r = compare(&c, &d, FOLD, &[json!(5)]).unwrap();
    assert_eq!(r["plan"][0]["operator"], "Hash Aggregate");
}
