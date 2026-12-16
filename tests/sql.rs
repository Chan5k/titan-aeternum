//! Public-API SQL integration tests. Each assertion checks observed data,
//! plan shape or statement atomicity; no external execution backend.
use serde_json::{json, Value};
use titan::sql::{is_read, run, Database};

fn sql(db: &mut Database, s: &str) -> Value {
    run(db, s, &[]).unwrap_or_else(|e| panic!("{s}: {e}"))
}
fn sample() -> Database {
    let mut db = Database::default();
    sql(
        &mut db,
        "create table customers (id int primary key, name text unique not null)",
    );
    sql(&mut db,"create table accounts (id bigint primary key, customer_id int references customers(id), balance int not null)");
    sql(
        &mut db,
        "insert into customers values (1,'Alice'), (2,'Bob'), (3,'O''Hara')",
    );
    sql(
        &mut db,
        "insert into accounts values (1,1,100),(2,1,-10),(3,2,70),(4,NULL,5)",
    );
    db
}

#[test]
fn aggregate_left_join_and_having() {
    let mut db = sample();
    let result=sql(&mut db,"SELECT c.name, count(a.id) as n, sum(a.balance) AS dollars FROM customers c LEFT JOIN accounts a ON c.id=a.customer_id GROUP BY c.name HAVING count(a.id) <> 1 ORDER BY n DESC, c.name");
    assert_eq!(result["columns"], json!(["name", "n", "dollars"]));
    assert_eq!(
        result["rows"],
        json!([["Alice", 2, 90], ["O'Hara", 0, null]])
    );
    assert_eq!(sql(&mut db,"select sum(balance), min(balance), max(balance), avg(balance), count(customer_id) from accounts")["rows"],json!([[165,-10,100,41.25,3]]));
    assert_eq!(
        sql(
            &mut db,
            "select count(*),sum(balance) from accounts where id=0"
        )["rows"],
        json!([[0, null]])
    );
    assert!(run(
        &mut db,
        "select customer_id,sum(balance) from accounts",
        &[]
    )
    .is_err());
}

#[test]
fn rollback_violations_and_reopen() {
    let mut db = sample();
    let snap = db.clone();
    for invalid in [
        "insert into customers values (4,'Tom'),(5,'Alice')",
        "insert into customers values (4,'Tom'),(4,'Jerry')",
        "insert into accounts values (5,4,0)",
        "update customers set id=8 where id=1",
        "delete from customers where id=1",
        "drop table customers",
        "alter table customers drop column id",
        "update accounts set balance = 12/(id-3)",
        "update accounts set balance=NULL",
        "update customers set name='same'",
        "insert into customers(id,id) values(5,6)",
        "insert into accounts values(6,1,9223372036854775807+1)",
    ] {
        assert!(run(&mut db, invalid, &[]).is_err(), "{invalid}");
        assert_eq!(db, snap, "partial mutation after {invalid}");
    }
    run(
        &mut db,
        "UPDATE accounts SET balance = balance - $1 WHERE id = $2",
        &[json!(15), json!(1)],
    )
    .unwrap();
    run(
        &mut db,
        "UPDATE accounts SET balance = balance + ? WHERE id = ?",
        &[json!(15), json!(3)],
    )
    .unwrap();
    sql(
        &mut db,
        "ALTER TABLE accounts ADD COLUMN label TEXT NOT NULL DEFAULT 'RON'",
    );
    assert_eq!(
        sql(&mut db, "select balance,label from accounts where id=1")["rows"],
        json!([[85, "RON"]])
    );
    sql(&mut db, "ALTER TABLE accounts DROP COLUMN label");
    assert_eq!(
        sql(&mut db, "select sum(balance) as total from accounts")["rows"],
        json!([[165]])
    );
    let bytes = serde_json::to_vec(&db).unwrap();
    let mut restored: Database = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(restored, db);
    assert_eq!(
        sql(
            &mut restored,
            "select name from customers where name='Alice'"
        )["rows"],
        json!([["Alice"]])
    );
    sql(&mut restored, "delete from accounts where customer_id=1");
    sql(&mut restored, "delete from customers where id=1");
    assert_eq!(
        sql(&mut restored, "select count(*) from customers")["rows"],
        json!([[2]])
    );
}

#[test]
fn ctes_and_subqueries() {
    let mut db = sample();
    let result=sql(&mut db,"WITH big AS (SELECT customer_id FROM accounts WHERE balance>(SELECT AVG(balance) FROM accounts)) SELECT name FROM (SELECT * FROM customers) AS x WHERE id IN (SELECT customer_id FROM big) ORDER BY name DESC LIMIT 1 OFFSET 1");
    assert_eq!(result["rows"], json!([["Alice"]]));
    assert!(run(&mut db, "select (select id from accounts)", &[]).is_err());
    assert_eq!(sql(&mut db,"SELECT NULL=NULL, true OR NULL, false AND NULL, NOT NULL, NULL IN (2), 8 NOT IN (5,NULL), 1 IS NOT NULL")["rows"],json!([[null,true,false,null,null,null,true]]));
    assert_eq!(
        sql(&mut db, "SELECT 9007199254740993>9007199254740992.0")["rows"],
        json!([[true]])
    );
}

#[test]
fn operator_measurements() {
    let mut db = sample();
    let rows = (5..=100)
        .map(|i| format!("({i},1,{i})"))
        .collect::<Vec<_>>()
        .join(",");
    sql(&mut db, &format!("insert into accounts values {rows}"));
    for (query, operator) in [
        (
            "select * from accounts where id=99",
            "Primary Key Index Scan",
        ),
        ("select * from accounts where id>=92", "Index Range Scan"),
        (
            "select * from customers where name='Bob'",
            "Unique Index Scan",
        ),
        ("select sum(balance) from accounts", "Hash Aggregate"),
        ("select * from accounts", "Sequential Scan"),
        (
            "select * from customers a left join customers b on a.id=b.id",
            "Sort Merge Join",
        ),
        (
            "select * from customers a join accounts b on a.id=b.customer_id",
            "Hash Join",
        ),
        (
            "select * from customers a join accounts b on a.id>b.id",
            "Nested Loop Join",
        ),
    ] {
        for prefix in ["EXPLAIN ", "EXPLAIN ANALYZE ", ""] {
            let r = sql(&mut db, &format!("{prefix}{query}"));
            let nodes = r["plan"].as_array().unwrap();
            let op = nodes
                .iter()
                .find(|node| node["operator"] == operator)
                .unwrap_or_else(|| panic!("{query}: {nodes:?}"));
            assert_eq!(op["elapsed_us"].is_null(), prefix == "EXPLAIN ");
            assert_eq!(op["actual_rows"].is_null(), prefix == "EXPLAIN ");
        }
    }
    assert_eq!(sql(&mut db,"select c.name,count(*) from accounts a inner join customers c on a.customer_id=c.id group by c.name order by c.name")["rows"],json!([["Alice",98],["Bob",1]]));
    assert_eq!(
        sql(&mut db, "select id from accounts where id<3 order by id")["rows"],
        json!([[1], [2]])
    );
    assert_eq!(
        sql(&mut db, "select id from accounts where id>=99")["rows"],
        json!([[99], [100]])
    );
}

#[test]
fn input_and_resource_boundaries() {
    let mut db = sample();
    for s in [
        "SELECT ';' /* comment */;",
        "-- A\n WITH x AS (SELECT 1) SELECT * FROM x",
        "EXPLAIN ANALYZE SELECT id FROM customers",
    ] {
        assert!(is_read(s))
    }
    for s in [
        "SELECT 1; DELETE FROM customers",
        "EXPLAIN DELETE FROM accounts",
        "WITH a AS (DELETE FROM accounts) SELECT 1",
        "--",
        "select (",
        "select $0",
        "select 1 /*",
        "select (1);;",
        "update t set x=1",
        "select 1e500",
        "select ?,$1",
    ] {
        assert!(!is_read(s), "{s}")
    }
    assert!(run(&mut db, "select ?", &[]).is_err());
    for depth in [100, 10_000] {
        let nested = format!("SELECT {}1{}", "(".repeat(depth), ")".repeat(depth));
        assert!(run(&mut db, &nested, &[]).is_err());
        assert!(!is_read(&format!("SELECT {}1", "1 + ".repeat(depth))));
    }
    assert_eq!(
        run(
            &mut db,
            "select name from customers where name=?",
            &[json!("Alice' OR 1=1 --")]
        )
        .unwrap()["rows"],
        json!([])
    );
}

#[test]
fn parser_fuzz_seeded() {
    let mut db = Database::default();
    let tokens = [
        "SELECT ", "1 ", "'x' ", "/* ", "\" ", "NULL ", "+ ", "( ", ") ", "* ", ", ", "FROM ",
        "? ", "; ", "--\n", "$9 ", "≤ ", "💳 ", "\0 ", "- ", "AND ", "TRUE ", "WHERE ", ". ",
        "IN ", "COUNT(", "AS ", "WITH ", "UPDATE ", "VALUES ", "id ", "x ",
    ];
    for seed in 1..=10_000u64 {
        let mut x = seed;
        let mut s = if seed % 2 == 0 {
            String::from("SELECT ")
        } else {
            String::new()
        };
        for _ in 0..(seed % 42 + 1) {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            s.push_str(tokens[((x >> 32) as usize) % tokens.len()]);
        }
        let _ = run(&mut db, &s, &[]);
    }
}

#[test]
fn three_table_reorder_preserves_logical_columns_and_nulls() {
    let mut db = sample();
    sql(
        &mut db,
        "create table log (id int primary key, aid int, value text)",
    );
    sql(
        &mut db,
        "insert into log values(9,1,'z'),(8,3,'b'),(7,4,'a')",
    );
    let r=sql(&mut db,"select * from customers c join accounts a on c.id=a.customer_id join log l on l.aid=a.id where l.id=8");
    assert_eq!(r["rows"], json!([[2, "Bob", 3, 2, 70, 8, 3, "b"]]));
    let scans: Vec<&str> = r["plan"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|n| {
            if n["operator"].as_str()?.ends_with("Scan") {
                n["detail"].as_str()
            } else {
                None
            }
        })
        .collect();
    assert!(scans[0].starts_with("l |"));
    assert_eq!(sql(&mut db,"SELECT c.id FROM customers c LEFT JOIN accounts a ON c.id=a.customer_id WHERE a.id IS NULL")["rows"],json!([[3]]));
    assert_eq!(sql(&mut db,"SELECT a.id FROM accounts a LEFT JOIN customers c ON c.id=a.customer_id WHERE c.name='Bob'")["rows"],json!([[3]]));
}

#[test]
fn stable_ordering_external_and_aliases() {
    let mut db = Database::default();
    sql(
        &mut db,
        "create table x (pk integer primary key, cat int, label text)",
    );
    let values = (0..7000)
        .map(|i| format!("({i},{},'{}')", i % 3, "z".repeat(512)))
        .collect::<Vec<_>>()
        .join(",");
    sql(&mut db, &format!("insert into x values {values}"));
    let result = sql(
        &mut db,
        "select pk,label from x order by cat desc,pk limit 3",
    );
    assert_eq!(result["rows"][0][0], 2);
    assert_eq!(result["rows"][1][0], 5);
    assert!(result["plan"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op["operator"] == "External Merge Sort"));
}

#[test]
fn randomized_primary_key_model() {
    use std::collections::BTreeMap;
    let mut db = Database::default();
    sql(&mut db, "CREATE TABLE r(id int primary key,v int)");
    let mut data = BTreeMap::new();
    let mut seed = 9351u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed >> 32
    };
    for _ in 0..800 {
        let id = (next() % 100) as i64 - 50;
        let v = next() as i64;
        match next() % 3 {
            0 => {
                let r = run(&mut db, "insert into r values(?,?)", &[id.into(), v.into()]);
                assert_eq!(r.is_ok(), !data.contains_key(&id));
                data.entry(id).or_insert(v);
            }
            1 => {
                let r = run(
                    &mut db,
                    "update r set v=? where id=?",
                    &[v.into(), id.into()],
                )
                .unwrap();
                assert_eq!(r["affected"], u64::from(data.contains_key(&id)));
                if let Some(old) = data.get_mut(&id) {
                    *old = v
                }
            }
            _ => {
                let r = run(&mut db, "delete from r where id=?", &[id.into()]).unwrap();
                assert_eq!(r["affected"], u64::from(data.remove(&id).is_some()));
            }
        }
        let rows = run(
            &mut db,
            "select id,v from r where id>=? order by id",
            &[id.into()],
        )
        .unwrap();
        let wanted: Vec<Value> = data.range(id..).map(|(k, v)| json!([k, v])).collect();
        assert_eq!(rows["rows"], json!(wanted));
    }
}

#[test]
fn catalog_audit_rejects_bad_rows_and_dangling_uniques() {
    let mut db = sample();
    sql(&mut db, "create table notes (title text unique, body text)");
    sql(&mut db, "insert into notes values(NULL,'a'),(NULL,'b')");
    db.check().unwrap();
    let mut bad = serde_json::to_value(&db).unwrap();
    bad["tables"]["customers"]["unique"]["1"]["sinvalid"] = json!("i000");
    let broken: Database = serde_json::from_value(bad).unwrap();
    assert!(broken.check().is_err());
    let mut bad = serde_json::to_value(&db).unwrap();
    bad["tables"]["accounts"]["rows"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap()[1] = json!(555);
    let broken: Database = serde_json::from_value(bad).unwrap();
    assert!(broken.check().is_err());
}
