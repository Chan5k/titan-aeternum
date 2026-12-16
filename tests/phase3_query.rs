//! Adaptive equijoin tests through the public SQL entry point.
use serde_json::{json, Value};
use titan::sql::{run, Database};

fn q(db: &mut Database, sql: &str) -> Value {
    run(db, sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"))
}
fn op<'a>(v: &'a Value, name: &str) -> &'a Value {
    v["plan"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["operator"] == name)
        .unwrap_or_else(|| panic!("missing {name} in {}", v["plan"]))
}
fn fixture() -> Database {
    let mut db = Database::default();
    q(
        &mut db,
        "CREATE TABLE small (id INT PRIMARY KEY, ref INT, ticket TEXT, real_ref REAL)",
    );
    q(
        &mut db,
        "CREATE TABLE big (id INT PRIMARY KEY, ticket TEXT UNIQUE, val INT)",
    );
    q(&mut db,"INSERT INTO small VALUES (1,98,'a98',98.0),(2,2,'a2',2.0),(3,2,'a2',2.5),(4,NULL,NULL,NULL),(5,1000,'bad',1000.0)");
    let rows = (1..=256)
        .map(|i| format!("({i},'a{i}',{})", i * 3))
        .collect::<Vec<_>>()
        .join(",");
    q(&mut db, &format!("INSERT INTO big VALUES {rows}"));
    db
}

#[test]
fn keyed_joins_preserve_stable_hash_probe_order_limits_and_aliases() {
    let mut db = fixture();
    for (on, node) in [
        ("s.ref=b.id", "Primary Key Index Probe"),
        ("b.ticket=s.ticket", "Unique Index Probe"),
    ] {
        let sql = format!("SELECT s.id,b.val FROM small s INNER JOIN big b ON {on}");
        let got = q(&mut db, &sql);
        let join = op(&got, "Index Nested Loop Join");
        assert!(join["detail"]
            .as_str()
            .unwrap()
            .contains("stable RHS order"));
        assert_eq!(join["actual_rows"], 3);
        assert_eq!(op(&got, node)["actual_rows"], 3);
        assert!(op(&got, node)["detail"]
            .as_str()
            .unwrap()
            .contains("4 probes, 3 hits"));
        assert_eq!(got["rows"], json!([[2, 6], [3, 6], [1, 294]]));
        assert_eq!(
            q(&mut db, &format!("{sql} LIMIT 2 OFFSET 1"))["rows"],
            json!([[3, 6], [1, 294]])
        );
        let dry = q(&mut db, &format!("EXPLAIN {sql}"));
        for plan in dry["plan"].as_array().unwrap() {
            assert!(plan["actual_rows"].is_null() && plan["elapsed_us"].is_null());
        }
        let measured = q(&mut db, &format!("EXPLAIN ANALYZE {sql}"));
        assert_eq!(op(&measured, node)["actual_rows"], 3);
        assert_eq!(measured["rows"], json!([]));
    }
}

#[test]
fn nulls_misses_repeats_and_post_join_where_are_not_lost() {
    let mut db = fixture();
    q(&mut db, "INSERT INTO big VALUES (400,NULL,1),(401,NULL,2)");
    let sql = "SELECT s.id,b.val FROM small s LEFT JOIN big b ON b.ticket=s.ticket";
    let got = q(&mut db, sql);
    assert_eq!(
        got["rows"],
        json!([[1, 294], [2, 6], [3, 6], [4, null], [5, null]])
    );
    assert_eq!(op(&got, "Unique Index Probe")["actual_rows"], 3);
    assert_eq!(op(&got, "Index Nested Loop Join")["actual_rows"], 5);
    assert_eq!(
        q(&mut db, &format!("{sql} WHERE b.id IS NULL"))["rows"],
        json!([[4, null], [5, null]])
    );
    assert_eq!(
        q(&mut db, &format!("{sql} WHERE s.id=999"))["rows"],
        json!([])
    );
    assert_eq!(
        q(
            &mut db,
            "SELECT s.id, b.val FROM small s JOIN big b ON s.ref=b.id WHERE b.id=2 ORDER BY s.id"
        )["rows"],
        json!([[2, 6], [3, 6]])
    );
    assert!(run(
        &mut db,
        "SELECT s.id FROM small s JOIN big b ON s.ref=b.id WHERE 1/(b.id-7)=1",
        &[]
    )
    .is_err());
    q(&mut db, "UPDATE big SET ticket='updated' WHERE id=2");
    q(&mut db, "DELETE FROM big WHERE id=98");
    db.check().unwrap();
    assert_eq!(
        q(&mut db, sql)["rows"],
        json!([[1, null], [2, null], [3, null], [4, null], [5, null]])
    );
}

#[test]
fn nonidentical_index_encodings_fall_back_without_changing_comparison_semantics() {
    let mut db = fixture();
    let got = q(
        &mut db,
        "SELECT s.id,b.id FROM small s LEFT JOIN big b ON s.real_ref=b.id ORDER BY s.id",
    );
    assert_eq!(
        got["rows"],
        json!([[1, 98], [2, 2], [3, null], [4, null], [5, null]])
    );
    assert!(op(&got, "Hash Join")["detail"]
        .as_str()
        .unwrap()
        .contains("incompatible index encoding"));
    assert!(run(
        &mut db,
        "SELECT s.id FROM small s JOIN big b ON s.ticket=b.id",
        &[]
    )
    .is_err());
    q(&mut db, "CREATE TABLE real_keys (id REAL PRIMARY KEY)");
    let rows = (0..128)
        .map(|i| format!("({i}.0)"))
        .collect::<Vec<_>>()
        .join(",");
    q(&mut db, &format!("INSERT INTO real_keys VALUES {rows}"));
    q(&mut db, "INSERT INTO small VALUES (6,NULL,NULL,-0.0)");
    let got = q(
        &mut db,
        "SELECT s.id FROM small s JOIN real_keys r ON s.real_ref=r.id ORDER BY s.id",
    );
    assert_eq!(got["rows"], json!([[1], [2], [6]]));
    assert_eq!(op(&got, "Primary Key Index Probe")["actual_rows"], 3);
}

#[test]
fn measured_cardinality_changes_algorithm_in_both_directions() {
    let mut db = fixture();
    q(&mut db, "CREATE TABLE many (id INT PRIMARY KEY, ref INT)");
    let rows = (0..256)
        .map(|i| format!("({i},{i})"))
        .collect::<Vec<_>>()
        .join(",");
    q(&mut db, &format!("INSERT INTO many VALUES {rows}"));
    let sql = "SELECT count(*) FROM many m JOIN big b ON m.ref=b.id WHERE m.ref < $1";
    let dry = run(&mut db, &format!("EXPLAIN {sql}"), &[json!(3)]).unwrap();
    assert!(op(&dry, "Hash Join")["detail"]
        .as_str()
        .unwrap()
        .contains("scan preferred"));
    let sparse = run(&mut db, sql, &[json!(3)]).unwrap();
    assert_eq!(sparse["rows"], json!([[2]]));
    assert!(op(&sparse, "Index Nested Loop Join")["detail"]
        .as_str()
        .unwrap()
        .contains("observed left 3"));
    let dense = run(&mut db, sql, &[json!(256)]).unwrap();
    assert_eq!(dense["rows"], json!([[255]]));
    assert!(op(&dense, "Hash Join")["detail"]
        .as_str()
        .unwrap()
        .contains("observed left 256"));
    let reverse = "SELECT count(*) FROM many m JOIN big b ON m.ref=b.id WHERE m.id<60 AND m.id>=0";
    // A range estimate stays at ceil(60 / 3), actual 60 cannot be probed cheaply.
    q(&mut db, "DELETE FROM many WHERE id>=60");
    op(
        &q(&mut db, &format!("EXPLAIN {reverse}")),
        "Index Nested Loop Join",
    );
    let dense = q(&mut db, reverse);
    assert_eq!(dense["rows"], json!([[59]]));
    op(&dense, "Hash Join");
}

#[test]
fn reorder_multiway_keeps_original_slots_and_uses_both_indexes() {
    let mut db = fixture();
    let sql="SELECT x.id,s.ticket,y.val FROM big x JOIN small s ON x.ticket=s.ticket JOIN big y ON y.id=s.ref WHERE s.id=1";
    let got = q(&mut db, sql);
    assert_eq!(got["rows"], json!([[98, "a98", 294]]));
    assert_eq!(op(&got, "Unique Index Probe")["actual_rows"], 1);
    assert_eq!(op(&got, "Primary Key Index Probe")["actual_rows"], 1);
    let star=q(&mut db,"SELECT b.*,s.* FROM big b JOIN small s ON s.ref=b.id JOIN big y ON y.id=s.ref WHERE s.id=1");
    assert_eq!(star["rows"], json!([[98, "a98", 294, 1, 98, "a98", 98.0]]));
}

#[test]
fn generated_transcripts_match_independent_nested_loop_oracle() {
    let mut db = fixture();
    let mut state = 0xEBCD_0042u64;
    let mut draw = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        state >> 32
    };
    for _ in 0..100 {
        let mut ins = vec![];
        let mut expected = vec![];
        for i in 0..12 {
            let r = draw() % 300;
            let v = if draw() % 7 == 0 { None } else { Some(r) };
            let id = v.map_or("NULL".to_string(), |n| n.to_string());
            let ticket = v.map_or("NULL".to_string(), |n| format!("'a{n}'"));
            ins.push(format!("({i},{id},{ticket},NULL)"));
            let hit = (1..=256).find(|n| Some(*n) == v);
            expected.push(json!([i, hit.map(|j| 3 * j)]));
        }
        q(&mut db, "DELETE FROM small");
        q(
            &mut db,
            &format!("INSERT INTO small VALUES {}", ins.join(",")),
        );
        for on in ["s.ref=b.id", "s.ticket=b.ticket"] {
            let left = q(
                &mut db,
                &format!("SELECT s.id,b.val FROM small s LEFT JOIN big b ON {on} ORDER BY s.id"),
            );
            assert_eq!(left["rows"], json!(expected));
            op(&left, "Index Nested Loop Join");
            let inner = q(
                &mut db,
                &format!("SELECT s.id,b.val FROM small s JOIN big b ON {on} ORDER BY s.id"),
            );
            assert_eq!(
                inner["rows"],
                json!(expected
                    .iter()
                    .filter(|v| !v[1].is_null())
                    .collect::<Vec<_>>())
            );
            op(&inner, "Index Nested Loop Join");
        }
    }
}

#[test]
fn runtime_row_bounds_do_not_reorder_later_join_through_derived_relation() {
    let mut db = fixture();
    // 5 outer rows and 256 right rows: baseline q1 joined in right PK
    // order, returning outer IDs [2,3,1]. Its old logical estimate of
    // 256 means a second hash join on 256 rows builds on the right, so
    // it must not reorder that sequence to [1,2,3] after using a probe.
    for sql in [
        "WITH q1 AS (SELECT s.id FROM small s JOIN big b ON b.id=s.ref) SELECT q1.id FROM q1 JOIN big c ON q1.id=c.id LIMIT 2",
        "SELECT q1.id FROM (SELECT s.id FROM small s JOIN big b ON b.id=s.ref) q1 JOIN big c ON q1.id=c.id LIMIT 2",
    ] {
        let got=q(&mut db,sql);
        let joins:Vec<_>=got["plan"].as_array().unwrap().iter().filter(|p|p["operator"]=="Index Nested Loop Join").collect();
        assert_eq!(joins.len(),2);
        assert_eq!(joins[0]["estimated_rows"],3);
        assert_eq!(joins[1]["estimated_rows"],5);
        assert_eq!(got["rows"],json!([[2],[3]]));
    }
}
