//! A bounded, immutable, single-table input to the *existing* SQL executor.
//! The actor selects candidate row addresses. Workers bind the projection,
//! evaluate filters, project, aggregate, order and encode the result. Row
//! versions are immutable: writes replace an Arc<Row>, never edit it.
use super::*;

const MAX_ROWS: usize = 128;
const MAX_CHARGE: usize = 2 * 1024 * 1024;
const MAX_COLUMNS: usize = 32;
const MAX_TEXT: usize = 2048;

struct Candidates {
    access: Access,
    rows: Vec<Arc<Row>>,
}

/// No constructor or field is public; execution cannot substitute a different
/// plan, schema, parameter set, table or role once the view has been cut.
pub struct IndexedView {
    // Contains ONLY the selected table's schema, no rows or index entries.
    schema: Database,
    query: Query,
    params: Vec<V>,
    n: usize,
    candidates: Candidates,
    charge: usize,
}

#[derive(Clone, Copy)]
pub(super) struct ScanCut<'a> {
    pub(super) n: usize,
    candidates: &'a Candidates,
    cancelled: &'a dyn Fn() -> bool,
}

impl ScanCut<'_> {
    pub(super) fn scan(
        self,
        access: &Access,
        descending: bool,
        cap: usize,
        append: &mut impl FnMut(&Row) -> R<usize>,
    ) -> R<()> {
        // Both path and encoded endpoints must match. Never treat a partial
        // range as a full scan if binding or planning rules later diverge.
        if *access != self.candidates.access {
            return Err("indexed read capture and execution disagree".into());
        }
        let rows = &self.candidates.rows;
        if cap > 0 {
            for i in 0..rows.len() {
                if (self.cancelled)() {
                    return Err("indexed read cancelled".into());
                }
                let row = &rows[if descending { rows.len() - 1 - i } else { i }];
                if append(row)? >= cap {
                    break;
                }
            }
        }
        Ok(())
    }
}

impl IndexedView {
    /// Logical admission units, not an allocator or process RSS measurement.
    pub fn charge(&self) -> usize {
        self.charge
    }

    pub fn execute(self, cancelled: &dyn Fn() -> bool) -> Result<V, String> {
        if cancelled() {
            return Err("indexed read cancelled".into());
        }
        let reader = Reader {
            db: &self.schema,
            params: &self.params,
            active: true,
            // The bounded cut does not need sort temporary files.
            spill: false,
        };
        let cut = ScanCut {
            n: self.n,
            candidates: &self.candidates,
            cancelled,
        };
        let relation = reader.execute_cut(self.query, &Ctes::new(), Some(cut))?;
        if cancelled() {
            return Err("indexed read cancelled".into());
        }
        result_json(relation, Mode::Run)
    }
}

// Permit no hidden sources (subqueries, nested IN, CTEs). Count literal
// and parameter expansion rather than charging the raw SQL only once.
fn simple(e: &Expr, params: &[V], nodes: &mut usize, text: &mut usize) -> Option<()> {
    *nodes = nodes.checked_sub(1)?;
    match e {
        Expr::Lit(v) => *text += v.as_str().map_or(0, str::len),
        Expr::Param(i) => *text += params.get(*i)?.as_str().map_or(0, str::len),
        Expr::Col(..) | Expr::Star(_) => (),
        Expr::Op(_, args) => {
            for a in args {
                simple(a, params, nodes, text)?;
            }
        }
        Expr::Agg(_, arg) => simple(arg, params, nodes, text)?,
        _ => return None,
    }
    (*text <= MAX_TEXT).then_some(())
}

impl Database {
    pub(crate) fn capture_indexed(&self, sql: &str, params: &[V]) -> Option<IndexedView> {
        if sql.len() > MAX_TEXT || params.len() > MAX_COLUMNS {
            return None;
        }
        validate_params(params).ok()?;
        if sort::size(params) > 4096 {
            return None;
        }
        let Stmt::Read(q, Mode::Run) = parse::parse(sql).ok()? else {
            return None;
        };
        if cfg!(feature = "convergence-decimal-lab") && decimal::uses(&q, self) {
            return None;
        }
        let [source] = q.from.as_slice() else {
            return None;
        };
        let Source::Table(name) = &source.source else {
            return None;
        };
        if !q.ctes.is_empty()
            || source.left
            || source.on.is_some()
            || source.alias.len() > 128
            || !q.group.is_empty()
            || q.having.is_some()
            || q.distinct
            || q.order.len() > 1
            || q.fields.len() > 16
            || (q.fields.len() > 1 && q.fields.iter().any(|(e, _)| matches!(e, Expr::Star(_))))
        {
            return None;
        }
        let (mut nodes, mut literals) = (64, 0);
        for expr in q
            .fields
            .iter()
            .map(|(e, _)| e)
            .chain(&q.filter)
            .chain(&q.limit)
            .chain(&q.offset)
            .chain(q.order.iter().map(|(e, _)| e))
        {
            simple(expr, params, &mut nodes, &mut literals)?;
        }
        let table = self.table(name).ok()?;
        if table.cols.len() > MAX_COLUMNS || table.cols.iter().any(|c| c.name.len() > 128) {
            return None;
        }
        let mut filter = q.filter.clone()?;
        bind(&mut filter, &table.fields(&source.alias), params, false).ok()?;
        let pred = local_filter(&filter, 0, table.cols.len())?;
        let access = Access::choose(table, Some(&pred));
        if matches!(access, Access::Sequential) {
            return None;
        }

        // Charge retained capacity as well as payload. Budget for candidate
        // rows, scan copies, projection duplication, sort keys, literals,
        // bindings and reply. No unbounded result fanout is eligible.
        let mut charge = 64 * 1024 + sql.len() * 96 + literals * 4;
        let mut rows = Vec::new();
        for (_, row) in access.open(table) {
            if rows.len() == MAX_ROWS {
                return None; // decline, NEVER truncate
            }
            let retained =
                row.iter()
                    .fold(64 + row.capacity() * std::mem::size_of::<V>(), |b, v| {
                        b.saturating_add(if let V::String(s) = v {
                            s.capacity()
                        } else {
                            0
                        })
                    });
            charge = charge
                .saturating_add(retained)
                .saturating_add(sort::size(row).saturating_mul(6 + q.fields.len()))
                .saturating_add(2 * literals + 256);
            if charge > MAX_CHARGE {
                return None;
            }
            rows.push(Arc::clone(row));
        }
        // SELECT needs names, types and key flags, not DDL defaults or
        // foreign-key names. Large unselected metadata never gets cloned.
        let cols = table
            .cols
            .iter()
            .map(|c| Column {
                name: c.name.clone(),
                kind: c.kind,
                primary: c.primary,
                unique: c.unique,
                nullable: c.nullable,
                reference: None,
                default: V::Null,
            })
            .collect();
        let mut schema = Database::default();
        schema.tables.insert(
            name.clone(),
            Arc::new(Table {
                cols,
                ..Table::default()
            }),
        );
        Some(IndexedView {
            schema,
            query: *q,
            params: params.to_vec(),
            n: table.rows.len(),
            candidates: Candidates { rows, access },
            charge,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Database {
        let mut db = Database::default();
        run(
            &mut db,
            "CREATE TABLE t(id INT PRIMARY KEY, label TEXT UNIQUE, n INT, flag BOOLEAN)",
            &[],
        )
        .unwrap();
        for i in 1..=144 {
            run(
                &mut db,
                "INSERT INTO t VALUES(?,?,?,?)",
                &[
                    V::from(i),
                    V::from(format!("tag-{i}")),
                    if i % 7 == 0 { V::Null } else { V::from(i * 3) },
                    V::from(i % 2 == 0),
                ],
            )
            .unwrap();
        }
        db
    }
    fn stable(mut v: V) -> V {
        for p in v["plan"].as_array_mut().unwrap() {
            p.as_object_mut().unwrap().remove("elapsed_us");
        }
        v
    }

    #[test]
    fn compares_indexed_serial_results_plans_and_errors() {
        let mut db = fixture();
        for (text, args) in [
            ("SELECT * FROM t WHERE id=?", vec![json!(1)]),
            ("SELECT label FROM t WHERE $1=t.id",vec![json!(145)]),
            ("SELECT id FROM t WHERE label='tag-10'", vec![]),
            ("SELECT t.* FROM t WHERE label='missing'",vec![]),
            ("SELECT id, n*3 AS score FROM t WHERE id>=? AND id<? ORDER BY id DESC LIMIT 10 OFFSET 1",vec![json!(20),json!(99)]),
            ("SELECT n, label FROM t WHERE id>140 AND flag ORDER BY label",vec![]),
            ("SELECT id FROM t WHERE id=2 AND false",vec![]),
            ("SELECT n FROM t WHERE id>4 AND id<4",vec![]),
            ("SELECT count(*),sum(n),count(n) FROM t WHERE id>=40 AND id<=70",vec![]),
            ("SELECT 1/0 FROM t WHERE label='tag-5'",vec![]),
            ("SELECT absent FROM t WHERE id=5",vec![]),
            ("SELECT x.id FROM t x WHERE x.id>60 AND x.flag=true ORDER BY 1 LIMIT 0",vec![]),
        ] {
            let expected = run(&mut db, text, &args).map(stable);
            let captured = db.capture_indexed(text,&args).expect(text);
            assert_eq!(expected,captured.execute(&|| false).map(stable),"{text}");
        }
        for i in 0..145 {
            let p = &[V::from(i), V::from(i + 11), V::from(i % 4)];
            let text = "SELECT n,id FROM t WHERE id>=? AND id<? AND n%4=? ORDER BY n DESC";
            let expected = run(&mut db, text, p).map(stable);
            assert_eq!(
                expected,
                db.capture_indexed(text, p)
                    .unwrap()
                    .execute(&|| false)
                    .map(stable)
            );
        }
    }

    #[test]
    fn no_shared_table_or_hidden_source_and_no_truncated_range() {
        let mut db = fixture();
        for text in [
            "SELECT id FROM t",
            "SELECT label FROM t WHERE id>=1",
            "EXPLAIN SELECT id FROM t WHERE id=1",
            "SELECT (SELECT id FROM t WHERE id=2) FROM t WHERE id=1",
            "SELECT id FROM t WHERE id=1 AND n IN (SELECT n FROM t)",
            "WITH a AS (SELECT * FROM t) SELECT * FROM a WHERE id=1",
            "SELECT t.id FROM t JOIN t u ON t.id=u.id WHERE t.id=1",
            "UPDATE t SET n=n+1 WHERE id=2",
        ] {
            assert!(db.capture_indexed(text, &[]).is_none(), "{text}");
        }
        let text = "SELECT n FROM t WHERE id=2";
        let cut = db.capture_indexed(text, &[]).unwrap();
        assert_eq!(Arc::strong_count(&db.tables["t"]), 1);
        assert_eq!(Arc::weak_count(&db.tables["t"]), 0);
        let source = &db.tables["t"].rows[&encode(&V::from(2))];
        let pinned = Arc::downgrade(source);
        assert_eq!(Arc::strong_count(source), 2);
        let (_, edit) = db
            .plan_point("UPDATE t SET n=100 WHERE id=2", &[])
            .unwrap()
            .unwrap();
        let pointer = Arc::as_ptr(&db.tables["t"]);
        db.apply_point(&edit.unwrap()).unwrap();
        assert_eq!(pointer, Arc::as_ptr(&db.tables["t"]));
        assert_eq!(pinned.strong_count(), 1);
        assert_eq!(cut.execute(&|| false).unwrap()["rows"], json!([[6]]));
        assert_eq!(pinned.strong_count(), 0);
        assert_eq!(
            db.capture_indexed(text, &[])
                .unwrap()
                .execute(&|| false)
                .unwrap()["rows"],
            json!([[100]])
        );
    }

    #[test]
    fn memory_limits_cancel_and_wrong_binding_fail_closed() {
        let mut db = fixture();
        let text = "SELECT * FROM t WHERE id>=17";
        let cut = db.capture_indexed(text, &[]).unwrap();
        assert_eq!(cut.candidates.rows.len(), MAX_ROWS);
        let n = std::cell::Cell::new(0);
        let error = cut
            .execute(&|| {
                n.set(n.get() + 1);
                n.get() > 10
            })
            .unwrap_err();
        assert_eq!(n.get(), 11);
        assert!(error.contains("cancelled"));
        let mut wrong = db
            .capture_indexed("SELECT id FROM t WHERE id=?", &[json!(8)])
            .unwrap();
        wrong.params = vec![json!(7)];
        assert!(wrong.execute(&|| false).unwrap_err().contains("disagree"));
        run(
            &mut db,
            "UPDATE t SET label=? WHERE id=1",
            &[json!("x".repeat(300_000))],
        )
        .unwrap();
        assert!(db
            .capture_indexed("SELECT * FROM t WHERE id=1", &[])
            .is_none());
    }
}
