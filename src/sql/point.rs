//! Staged, typed point changes on the serving SQL engine, not a second SQL
//! interpreter. Build the write set on an immutable view. Only the transaction
//! layer may publish it, after the corresponding durable batch has succeeded.
use super::*;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PointWrite {
    pub table: String,
    pub key: i64,
    pub before: Option<Row>,
    pub after: Option<Row>,
}

#[derive(Default)]
struct PointEdits {
    remove: BTreeSet<String>,
    add: Vec<Row>,
}

impl Database {
    // A changed PK or an incoming FK could require consulting (or changing)
    // other rows. Keep all tables involved in a reference on the legacy path.
    fn point_table(&self, name: &str) -> Option<(&Table, usize)> {
        let table = self.tables.get(name)?.as_ref();
        let pk = table.pk()?;
        if typed::present(table) || table.cols[pk].kind != Kind::Integer
            || table.cols.iter().any(|c| c.reference.is_some())
            || self.tables.values().any(|other| {
                other.cols.iter().any(|c| {
                    c.reference
                        .as_ref()
                        .and_then(Reference::target)
                        .is_some_and(|(parent, _)| parent == name)
                })
            })
        {
            return None;
        }
        Some((table, pk))
    }

    /// None declines this statement to the full execution path. A successful
    /// result with no write means a primary-key probe matched zero rows.
    pub(crate) fn plan_point(&self, sql: &str, params: &[V]) -> Option<R<(V, Option<PointWrite>)>> {
        let start = Instant::now();
        let stmt = parse::parse(sql).ok()?;
        let name = match &stmt {
            Stmt::Insert(name, _, rows) if rows.len() == 1 => name,
            Stmt::Update(name, _, _) | Stmt::Delete(name, _) => name,
            _ => return None,
        };
        let (table, pk) = self.point_table(name)?;
        let plan = validate_params(params)
            .and_then(|_| prepare_dml(self, stmt, params, true))
            .transpose()?;
        Some(plan.and_then(|dml| {
            let result = write_result(dml.label, &dml.name, dml.affected, start)?;
            if dml.affected == 0 {
                return Ok((result, None));
            }
            if dml.affected != 1 || dml.remove.len() > 1 || dml.edits.rows.len() > 1 {
                return Err("point plan produced multiple changes".into());
            }
            let before = dml.remove.first().map(|k| table.rows[k].as_ref().clone());
            let after = dml
                .edits
                .rows
                .into_values()
                .next()
                .map(Arc::unwrap_or_clone);
            let key = before
                .as_ref()
                .or(after.as_ref())
                .and_then(|row| row[pk].as_i64())
                .ok_or("missing integer primary key")?;
            Ok((
                result,
                Some(PointWrite {
                    table: dml.name,
                    key,
                    before,
                    after,
                }),
            ))
        }))
    }

    /// Encoded secondary index keys, identical to the SQL executor's keys.
    /// Nulls do not occupy UNIQUE slots and the primary is the row address.
    pub(crate) fn point_indexes(&self, name: &str, row: &[V]) -> R<Vec<(usize, String)>> {
        let (table, _) = self.point_table(name).ok_or("invalid point table")?;
        check_record(table, row)?;
        Ok(table
            .unique
            .keys()
            .filter(|&&i| !row[i].is_null())
            .map(|&i| (i, encode(&row[i])))
            .collect())
    }

    /// The actor has released its old shadow image and no session pins the
    /// head. A shared table here would silently turn one mutation into a
    /// whole-table COW clone. Fail closed and let the owner reopen the WAL.
    pub(crate) fn apply_point(&mut self, write: &PointWrite) -> R<()> {
        let mut edits = PointEdits::default();
        self.collect_point(write, &mut edits)?;
        let delta = self.prepare_change(&write.table, &edits.remove, edits.add)?;
        let table = self
            .tables
            .get_mut(&write.table)
            .and_then(Arc::get_mut)
            .ok_or("incremental point table unexpectedly shared")?;
        delta.apply(table, &edits.remove);
        Ok(())
    }

    fn collect_point(&self, write: &PointWrite, edits: &mut PointEdits) -> R<()> {
        let (table, pk) = self
            .point_table(&write.table)
            .ok_or("invalid point table")?;
        let key = encode(&V::from(write.key));
        let original = table.rows.get(&key).map(Arc::as_ref);
        // serde_json::Value compares -0.0 and +0.0 equal. Recovery must
        // match even the sign bit to preserve canonical snapshot bytes.
        if original != write.before.as_ref()
            || original.is_some_and(|row| {
                row.iter().zip(write.before.iter().flatten()).any(|(a, b)| {
                    a.is_f64() && a.as_f64().map(f64::to_bits) != b.as_f64().map(f64::to_bits)
                })
            })
        {
            return Err("point before image does not match anchor".into());
        }
        if write.before.is_some() {
            if !edits.remove.insert(key) {
                return Err("duplicate point address".into());
            }
        } else if write.after.is_none() {
            return Err("empty point record".into());
        }
        if let Some(row) = &write.after {
            check_record(table, row)?;
            if row[pk].as_i64() != Some(write.key) {
                return Err("point row has an incorrect key".into());
            }
            // Duplicate INSERT addresses are detected by the shared
            // staging logic, before it applies anything to any table.
            edits.add.push(row.clone());
        }
        Ok(())
    }

    /// Apply a coalesced overlay against its original anchor. Stage every
    /// table first, allowing a UNIQUE value to move to a different primary
    /// even if that primary sorts earlier than the previous owner.
    pub(crate) fn recover_points(&mut self, writes: &[PointWrite]) -> R<()> {
        let mut grouped: BTreeMap<&str, PointEdits> = BTreeMap::new();
        for write in writes {
            self.collect_point(write, grouped.entry(&write.table).or_default())?;
        }
        let mut prepared = Vec::with_capacity(grouped.len());
        for (name, edits) in grouped {
            let delta = self.prepare_change(name, &edits.remove, edits.add)?;
            prepared.push((name, edits.remove, delta));
        }
        for (name, remove, delta) in prepared {
            let table = self
                .tables
                .get_mut(name)
                .ok_or("missing staged point table")?;
            delta.apply(Arc::make_mut(table), &remove);
        }
        Ok(())
    }

    /// Exact canonical JSON snapshot length using the state *before* this
    /// validated write. An integer-PK mutation never changes schema or serial;
    /// only the row map and possibly secondary UNIQUE maps have new entries.
    pub(crate) fn point_image_size(&self, old_size: usize, write: &PointWrite) -> R<usize> {
        let (table, _) = self
            .point_table(&write.table)
            .ok_or("invalid point table")?;
        let key = encode(&V::from(write.key));
        let before = write.before.as_ref();
        let after = write.after.as_ref();
        let mut size = map_edit_size(
            old_size,
            table.rows.len(),
            before.map(|r| (key.as_str(), r)),
            after.map(|r| (key.as_str(), r)),
        )?;
        for (&column, index) in &table.unique {
            let index_key = |row: &Row| row.get(column).filter(|v| !v.is_null()).map(encode);
            let prev = before.and_then(index_key);
            let next = after.and_then(index_key);
            if prev != next {
                size = map_edit_size(
                    size,
                    index.len(),
                    prev.as_deref().map(|k| (k, &key)),
                    next.as_deref().map(|k| (k, &key)),
                )?;
            }
        }
        Ok(size)
    }
}

// Staged rows are already coerced to their target column types. A recovered
// row must not require another normalization (e.g. integer to SQL REAL).
fn check_record(table: &Table, row: &[V]) -> R<()> {
    if row.len() != table.cols.len() {
        return Err("point row width mismatch".into());
    }
    for (col, value) in table.cols.iter().zip(row) {
        if col.clean(value.clone())? != *value {
            return Err("noncanonical point field".into());
        }
    }
    Ok(())
}

fn map_edit_size<T: Serialize>(
    mut size: usize,
    mut count: usize,
    old: Option<(&str, &T)>,
    new: Option<(&str, &T)>,
) -> R<usize> {
    // JSON object entries are quoted, escaped keys followed by ':' and
    // canonical values. The enclosing braces are fixed even for empty maps.
    let entry = |(key, value): (&str, &T), others: usize| -> R<usize> {
        let key_size = serde_json::to_vec(key).map_err(|e| e.to_string())?.len();
        let value_size = serde_json::to_vec(value).map_err(|e| e.to_string())?.len();
        key_size
            .checked_add(value_size)
            .and_then(|n| n.checked_add(1 + usize::from(others > 0)))
            .ok_or_else(|| "point entry size overflow".into())
    };
    if let Some(pair) = old {
        count = count.checked_sub(1).ok_or("point index size underflow")?;
        size = size
            .checked_sub(entry(pair, count)?)
            .ok_or("point image size underflow")?;
    }
    if let Some(pair) = new {
        size = size
            .checked_add(entry(pair, count)?)
            .ok_or("point image size overflow")?;
    }
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};

    fn schema() -> Database {
        let mut db = Database::default();
        run(
            &mut db,
            "CREATE TABLE t(tag TEXT UNIQUE, id INT PRIMARY KEY, \
            n INT NOT NULL DEFAULT 0, f REAL UNIQUE, b BOOLEAN)",
            &[],
        )
        .unwrap();
        db
    }

    fn sql_result(mut result: V) -> V {
        result["plan"][0]
            .as_object_mut()
            .unwrap()
            .remove("elapsed_us");
        result
    }

    // Public SQL is the oracle for pre-existing wire semantics. Check the
    // canonical image bytes and exact image length after *every* operation.
    fn compare(db: &mut Database, sql: &str, params: &[V]) {
        let orig = serde_json::to_vec(db).unwrap();
        let mut legacy = db.clone();
        let expected = run(&mut legacy, sql, params).map(sql_result);
        let point = db.plan_point(sql, params).expect("must be eligible");
        assert_eq!(orig, serde_json::to_vec(db).unwrap(), "plan changed data");
        assert_eq!(expected, point.clone().map(|(v, _)| sql_result(v)), "{sql}");
        let mut size = orig.len();
        if let Ok((result, write)) = point {
            assert_eq!(result["affected"], json!(usize::from(write.is_some())));
            if let Some(write) = write {
                size = db.point_image_size(size, &write).unwrap();
                db.apply_point(&write).unwrap();
            }
        }
        let bytes = serde_json::to_vec(db).unwrap();
        assert_eq!(bytes.len(), size, "{sql}");
        assert_eq!(bytes, serde_json::to_vec(&legacy).unwrap(), "{sql}");
        db.check().unwrap();
    }

    #[test]
    fn typed_rows_exact_bytes_missing_rows_and_constraints() {
        let mut db = schema();
        compare(
            &mut db,
            "INSERT INTO t(id,tag,f,b) VALUES(?,?,?,?)",
            &[
                json!(i64::MIN),
                json!("A\n\u{0}½\"\\ì🌊"),
                json!(-0.0),
                json!(false),
            ],
        );
        compare(
            &mut db,
            "INSERT INTO t(id,b) VALUES(?,TRUE)",
            &[json!(i64::MAX)],
        );
        compare(
            &mut db,
            "UPDATE t SET f=?,tag=? WHERE ?=id",
            &[json!(0.0), json!("duplicate float"), json!(i64::MAX)],
        );
        compare(
            &mut db,
            "UPDATE t SET f=3.25,tag='a''b' WHERE ?=id",
            &[json!(i64::MAX)],
        );
        compare(
            &mut db,
            "UPDATE t SET f=NULL,tag=NULL WHERE id=?",
            &[json!(i64::MIN)],
        );
        compare(
            &mut db,
            "UPDATE t SET n=n+? WHERE id=? AND b",
            &[json!(3), json!(i64::MAX)],
        );
        compare(&mut db, "UPDATE t SET n=1/0 WHERE id=12", &[]);
        compare(&mut db, "DELETE FROM t WHERE id=11", &[]);
        compare(&mut db, "DELETE FROM t WHERE id=?", &[json!(i64::MAX)]);
        compare(&mut db, "DELETE FROM t WHERE id=?", &[json!(i64::MIN)]);
        for sql in [
            "INSERT INTO t(id) VALUES(1)",
            "INSERT INTO t(id) VALUES(1)",
            "INSERT INTO t(id) VALUES('text')",
            "UPDATE t SET n=NULL WHERE id=1",
            "UPDATE t SET n=1/0 WHERE id=1",
            "UPDATE t SET n=9223372036854775807+1 WHERE id=1",
            "UPDATE t SET n=1,n=3 WHERE id=1",
        ] {
            compare(&mut db, sql, &[]);
        }
        compare(&mut db, "UPDATE t SET tag=? WHERE id=1", &[json!({})]);
        compare(&mut db, "UPDATE t SET tag=? WHERE id=1", &[]);
        assert_eq!(
            run(&mut db, "SELECT id,n FROM t WHERE id=1", &[]).unwrap()["rows"],
            json!([[1, 0]])
        );
    }

    #[test]
    fn seeded_secondary_index_and_length_transitions() {
        let mut db = schema();
        let mut rng = StdRng::seed_from_u64(0xB17E_A117);
        for _ in 0..512 {
            let id = json!(rng.gen_range(-16..=16));
            let tag = if rng.gen_bool(0.35) {
                V::Null
            } else {
                json!(format!("e\"-\n{}", rng.gen_range(0..=23)))
            };
            match rng.gen_range(0..=3) {
                0 => compare(&mut db, "INSERT INTO t(id,tag) VALUES(?,?)", &[id, tag]),
                1 => compare(&mut db, "UPDATE t SET tag=? WHERE id=?", &[tag, id]),
                2 => compare(&mut db, "UPDATE t SET n=n+500 WHERE id=?", &[id]),
                _ => compare(&mut db, "DELETE FROM t WHERE id=?", &[id]),
            }
        }
    }

    #[test]
    fn overlay_recovery_allows_swaps_and_rejects_bad_records_atomically() {
        let mut db = schema();
        run(
            &mut db,
            "INSERT INTO t VALUES('A',1,5,0.0,NULL),('B',2,2,NULL,true)",
            &[],
        )
        .unwrap();
        run(
            &mut db,
            "CREATE TABLE u(id INT PRIMARY KEY, label TEXT UNIQUE)",
            &[],
        )
        .unwrap();
        run(&mut db, "INSERT INTO u VALUES(1,'old'),(2,'other')", &[]).unwrap();
        let mut left = db
            .plan_point("UPDATE t SET tag='free' WHERE id=1", &[])
            .unwrap()
            .unwrap()
            .1
            .unwrap();
        let mut right = db
            .plan_point("UPDATE t SET tag='free' WHERE id=2", &[])
            .unwrap()
            .unwrap()
            .1
            .unwrap();
        left.after.as_mut().unwrap()[0] = json!("B");
        right.after.as_mut().unwrap()[0] = json!("A");
        let before = serde_json::to_vec(&db).unwrap();
        for mut bad in [
            left.clone(),
            right.clone(),
            PointWrite {
                table: "u".into(),
                key: 1,
                before: Some(vec![json!(1), json!("old")]),
                after: Some(vec![json!(1), json!("other")]),
            },
            PointWrite {
                table: "u".into(),
                key: 3,
                before: None,
                after: None,
            },
        ] {
            assert!(db
                .recover_points(&[left.clone(), right.clone(), bad.clone()])
                .is_err());
            bad.key = 4;
            assert!(db
                .recover_points(&[left.clone(), right.clone(), bad])
                .is_err());
            assert_eq!(before, serde_json::to_vec(&db).unwrap());
        }
        let mut bad = left.clone();
        bad.before.as_mut().unwrap()[3] = json!(-0.0);
        assert!(db.recover_points(&[bad, right.clone()]).is_err());
        for after in [
            vec![],
            vec![json!("B"), json!(4), json!(5), json!(0.0), V::Null],
            vec![json!("B"), json!(1), json!(5), json!(0), V::Null],
            vec![json!("B"), json!(1), V::Null, json!(0.0), V::Null],
            vec![json!("B"), json!(1), json!(5), json!(0.0), json!("bad")],
        ] {
            let mut bad = left.clone();
            bad.after = Some(after);
            assert!(db.recover_points(&[bad, right.clone()]).is_err());
            assert_eq!(before, serde_json::to_vec(&db).unwrap());
        }
        assert_eq!(
            db.point_indexes("t", left.after.as_ref().unwrap()).unwrap(),
            vec![(0, "sB".to_owned()), (3, encode(&json!(0.0)))]
        );
        db.recover_points(&[right, left]).unwrap();
        db.check().unwrap();
        let read = run(&mut db, "SELECT id FROM t WHERE tag='A'", &[]).unwrap();
        assert_eq!(read["rows"], json!([[2]]));
        assert!(read["plan"]
            .as_array()
            .unwrap()
            .iter()
            .any(|op| op["operator"] == "Unique Index Scan"));
    }

    #[test]
    fn published_point_refuses_shared_table_without_cow_or_side_effects() {
        let mut db = schema();
        run(&mut db, "INSERT INTO t(id,tag) VALUES(1,'old')", &[]).unwrap();
        let write = db
            .plan_point("UPDATE t SET tag='new' WHERE id=1", &[])
            .unwrap()
            .unwrap()
            .1
            .unwrap();
        let alias = db.clone();
        let before = serde_json::to_vec(&db).unwrap();
        assert_eq!(
            db.apply_point(&write).unwrap_err(),
            "incremental point table unexpectedly shared"
        );
        assert!(Arc::ptr_eq(&db.tables["t"], &alias.tables["t"]));
        assert_eq!(serde_json::to_vec(&db).unwrap(), before);
        drop(alias);
        let weak = Arc::downgrade(&db.tables["t"]);
        assert!(db.apply_point(&write).is_err());
        assert_eq!(serde_json::to_vec(&db).unwrap(), before);
        drop(weak);
        let address = Arc::as_ptr(&db.tables["t"]);
        db.apply_point(&write).unwrap();
        assert_eq!(address, Arc::as_ptr(&db.tables["t"]));
        assert_eq!(
            run(&mut db, "SELECT tag FROM t WHERE id=1", &[]).unwrap()["rows"],
            json!([["new"]])
        );
        db.check().unwrap();
    }

    #[test]
    fn declines_non_point_and_foreign_key_shapes() {
        let mut db = schema();
        for sql in [
            "CREATE TABLE unindexed(n INT)",
            "CREATE TABLE words(k TEXT PRIMARY KEY)",
            "CREATE TABLE p(id INT PRIMARY KEY)",
            "CREATE TABLE c(id INT PRIMARY KEY, ref INT REFERENCES p(id))",
        ] {
            run(&mut db, sql, &[]).unwrap();
        }
        for sql in [
            "DELETE FROM t",
            "UPDATE t SET n=0 WHERE id>1",
            "UPDATE t SET n=0 WHERE tag='a'",
            "UPDATE t SET id=2 WHERE id=1",
            "UPDATE t SET n=1 WHERE id=1 OR id=2",
            "INSERT INTO t(id) VALUES(1),(2)",
            "INSERT INTO unindexed VALUES(1)",
            "DELETE FROM words WHERE k='A'",
            "INSERT INTO p VALUES(1)",
            "INSERT INTO c VALUES(1,1)",
            "SELECT * FROM t WHERE id=1",
            "DROP TABLE t",
        ] {
            assert_eq!(db.plan_point(sql, &[]), None, "{sql}");
        }
    }
}
