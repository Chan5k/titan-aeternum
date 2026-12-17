//! Optional physical templates for a *fenced* autocommit read. A cache entry
//! is neither a capability nor a snapshot. Protocol authorization, read-only
//! parsing and the applied quorum frontier must be checked on EVERY invocation.
use super::*;
use std::collections::VecDeque;
use std::sync::Mutex;

const CAPACITY: usize = 16;
const MAX_TEMPLATE: usize = 512;
const MAX_COLUMNS: usize = 32;
const MAX_NAME: usize = 64;
const LANES: usize = 64;

#[derive(Default)]
pub(crate) struct ReadPlans(Mutex<Cache>);

#[derive(Default)]
struct Cache {
    plans: VecDeque<Template>,
    prepared: u64,
    hits: u64,
    invalidated: u64,
    evicted: u64,
    fallback: u64,
    indexed: u64,
    aggregates: u64,
}

// Full ordered *read layout*, not a table pointer, a hash or a row count.
// Defaults and FK target identities cannot affect these two SELECT shapes.
#[derive(PartialEq)]
struct Layout(String, Kind, bool, bool, bool);

struct Template {
    text: String,
    table: String,
    layout: Vec<Layout>,
    key: usize,
    names: Fields,
    shape: Shape,
}

enum Shape {
    Indexed { slots: Vec<usize>, needed: usize },
    CountSum,
}

impl ReadPlans {
    pub(crate) fn stats(&self) -> V {
        let Ok(c) = self.0.try_lock() else {
            return json!({"available":false});
        };
        json!({"available":true, "capacity":CAPACITY,"resident":c.plans.len(),
            "prepared":c.prepared, "hits":c.hits, "invalidated":c.invalidated, "evicted":c.evicted,
            "fallback":c.fallback, "indexed":c.indexed, "aggregates":c.aggregates})
    }

    pub(crate) fn read(&self, db: &Database, text: &str, params: &[V]) -> R<V> {
        validate_params(params)?;
        // Only parameterized SQL with simple, unquoted identifiers can
        // enter this cache. Never retain comments, literal or bound values.
        if let [v] = params {
            if text.len() <= MAX_TEMPLATE
                && !v.is_null()
                && text.bytes().all(|b| {
                    b.is_ascii_alphanumeric()
                        || b.is_ascii_whitespace()
                        || b"_$?,.;()*=>".contains(&b)
                })
            {
                if let Ok(mut cache) = self.0.try_lock() {
                    if let Some(result) = cache.lookup(db, text, v) {
                        return result;
                    }
                    // Cold path parses only once here and takes the ordinary
                    // interpreter on any unsupported shape or binding.
                    let Stmt::Read(q, mode) = parse::parse(text)? else {
                        return Err("read barrier requires read-only SQL".into());
                    };
                    if mode == Mode::Run {
                        if let Some(plan) = Template::compile(db, text, &q, v) {
                            if cache.plans.len() == CAPACITY {
                                cache.plans.pop_front();
                                cache.evicted = cache.evicted.saturating_add(1);
                            }
                            cache.plans.push_back(plan);
                            cache.prepared = cache.prepared.saturating_add(1);
                            let index = cache.plans.len() - 1;
                            return cache.execute(index, db, v);
                        }
                    }
                    cache.fallback = cache.fallback.saturating_add(1);
                    drop(cache);
                    return read(db, *q, params, mode);
                }
            }
        }
        // Contention or a poisoned/admission-rejected cache cannot alter semantics.
        if let Ok(mut c) = self.0.try_lock() {
            c.fallback = c.fallback.saturating_add(1);
        }
        let Stmt::Read(q, mode) = parse::parse(text)? else {
            return Err("read barrier requires read-only SQL".into());
        };
        read(db, *q, params, mode)
    }
}

impl Cache {
    fn lookup(&mut self, db: &Database, sql: &str, v: &V) -> Option<R<V>> {
        let index = self.plans.iter().position(|p| p.text == sql)?;
        let p = &self.plans[index];
        if !db.table(&p.table).is_ok_and(|t| p.matches(t)) {
            self.plans.remove(index);
            self.invalidated = self.invalidated.saturating_add(1);
            return None;
        }
        // Cross-numeric comparisons require the reference evaluator. A type
        // mismatch is not a cache hit and does not invalidate a valid layout.
        if !same_type(p.layout[p.key].1, v) {
            return None;
        }
        self.hits = self.hits.saturating_add(1);
        Some(self.execute(index, db, v))
    }

    fn execute(&mut self, index: usize, db: &Database, v: &V) -> R<V> {
        let p = &self.plans[index];
        let t = db.table(&p.table)?;
        let relation = match &p.shape {
            Shape::Indexed { slots, needed } => {
                self.indexed = self.indexed.saturating_add(1);
                p.point(t, v, slots, *needed)?
            }
            Shape::CountSum => {
                self.aggregates = self.aggregates.saturating_add(1);
                p.count_sum(t, v.as_i64().ok_or("expected integer")?)?
            }
        };
        result_json(relation, Mode::Run)
    }
}

fn same_type(kind: Kind, v: &V) -> bool {
    match kind {
        Kind::Integer => v.is_i64(),
        Kind::Text => v.is_string(),
        Kind::Boolean => v.is_boolean(),
        Kind::Uuid | Kind::Numeric38x12 => false, // typed lab tables use the regular guarded interpreter
        Kind::Real => v.is_f64() && v.as_f64().is_some_and(f64::is_finite),
    }
}

impl Template {
    fn compile(db: &Database, sql: &str, q: &Query, param: &V) -> Option<Self> {
        let [From {
            source: Source::Table(name),
            alias,
            on: None,
            left: false,
        }] = &q.from[..]
        else {
            return None;
        };
        if !q.ctes.is_empty()
            || q.distinct
            || !q.group.is_empty()
            || q.having.is_some()
            || !q.order.is_empty()
            || q.limit.is_some()
            || q.offset.is_some()
            || q.fields.is_empty()
            || q.fields.len() > MAX_COLUMNS
        {
            return None;
        }
        let t = db.table(name).ok()?;
        if typed::present(t) || t.cols.len() > MAX_COLUMNS || t.cols.iter().any(|c| c.name.len() > MAX_NAME) {
            return None;
        }
        let fields = t.fields(alias);
        let slot = |expr: &Expr| {
            let Expr::Col(..) = expr else { return None };
            let mut bound = expr.clone();
            bind(&mut bound, &fields, &[], false).ok()?;
            let Expr::Slot(i) = bound else { return None };
            Some(i)
        };
        let Expr::Op(op, args) = q.filter.as_ref()? else {
            return None;
        };
        let [left, Expr::Param(0)] = &args[..] else {
            return None;
        };
        let key = slot(left)?;
        let col = &t.cols[key];
        if !same_type(col.kind, param) {
            return None;
        }
        let shape = if op == "=" && col.unique {
            let slots = q
                .fields
                .iter()
                .map(|(e, _)| slot(e))
                .collect::<Option<Vec<_>>>()?;
            let needed = slots
                .iter()
                .copied()
                .chain([key])
                .collect::<BTreeSet<_>>()
                .len();
            Shape::Indexed { slots, needed }
        } else if op == ">=" && col.kind == Kind::Integer && !col.unique {
            let [(Expr::Agg(count, star), _), (Expr::Agg(sum, column), _)] = &q.fields[..] else {
                return None;
            };
            if count != "count"
                || !matches!(**star, Expr::Star(None))
                || sum != "sum"
                || slot(column)? != key
            {
                return None;
            }
            Shape::CountSum
        } else {
            return None;
        };
        let names = q
            .fields
            .iter()
            .map(|(e, alias)| {
                let name = match e {
                    Expr::Col(_, n) | Expr::Agg(n, _) => n,
                    _ => return None,
                };
                Some((String::new(), alias.as_ref().unwrap_or(name).clone()))
            })
            .collect::<Option<Fields>>()?;
        let layout = t
            .cols
            .iter()
            .map(|c| Layout(c.name.clone(), c.kind, c.primary, c.unique, c.nullable))
            .collect();
        Some(Self {
            text: sql.into(),
            table: name.clone(),
            layout,
            key,
            names,
            shape,
        })
    }

    fn matches(&self, t: &Table) -> bool {
        t.cols.len() == self.layout.len()
            && t.cols.iter().zip(&self.layout).all(|(c, l)| {
                c.name == l.0
                    && c.kind == l.1
                    && c.primary == l.2
                    && c.unique == l.3
                    && c.nullable == l.4
            })
    }

    fn point(&self, t: &Table, v: &V, slots: &[usize], needed: usize) -> R<Relation> {
        let start = Instant::now();
        let k = encode(v);
        let (op, access) = if t.cols[self.key].primary {
            ("Primary Key Index Scan", Access::Primary(k))
        } else {
            ("Unique Index Scan", Access::Unique(self.key, k))
        };
        let n = t.rows.len();
        let mut scan = Plan::new(
            op,
            format!(
                "prepared | {needed} of {} fields | filter pushed",
                t.cols.len()
            ),
            n.min(1),
            access.cost(n),
            vec![],
        );
        let row = access.open(t).next().map(|(_, r)| r);
        let row = if let Some(r) = row {
            let actual = r.get(self.key).ok_or("missing field")?;
            if !actual.is_null() && cmp(actual, v)?.is_eq() {
                // A conservative check falls back to the interpreter's exact
                // projected scan charge for very large, partly unused rows.
                if sort::size(r) > 192 * 1024 * 1024 {
                    let mut visible = vec![V::Null; t.cols.len()];
                    for &slot in slots.iter().chain([&self.key]) {
                        visible[slot] = r.get(slot).ok_or("missing field")?.clone();
                    }
                    if sort::size(&visible) > 192 * 1024 * 1024 {
                        return Err("scan materialization exceeds 192 MiB".into());
                    }
                }
                Some(r)
            } else {
                None
            }
        } else {
            None
        };
        scan.end(true, usize::from(row.is_some()), start);
        let start = Instant::now();
        let mut output = sort::SortBuffer::new(vec![], false);
        if let Some(row) = row {
            let result = slots
                .iter()
                .map(|&i| {
                    row.get(i)
                        .cloned()
                        .ok_or_else(|| "missing field".to_owned())
                })
                .collect::<R<Row>>()?;
            output.push(vec![], result)?;
        }
        let (rows, _) = output.finish()?;
        let mut plan = Plan::new(
            "Project",
            format!("{} fields | prepared", slots.len()),
            scan.estimate,
            scan.estimate,
            vec![scan],
        );
        plan.end(true, rows.len(), start);
        Ok(Relation {
            fields: self.names.clone(),
            rows,
            plan,
            sorted: None,
        })
    }

    // One contiguous 512-byte integer scratch column. NULLs have no valid
    // bit. Fold only selected values, widening BEFORE addition. No unsafe
    // intrinsics or CPU-specific assumptions; tail lanes are always masked.
    fn count_sum(&self, t: &Table, bound: i64) -> R<Relation> {
        let start = Instant::now();
        let mut rows = t.rows.values();
        let mut batch = [0i64; LANES];
        let mut count = 0usize;
        let mut sum = 0i128;
        let mut chunks = 0;
        // The reference scan keeps only our integer slot and NULLs, hence
        // a fixed charge even if unrelated TEXT is present.
        let row_bytes = sort::size(&vec![V::Null; t.cols.len()]);
        loop {
            let mut valid = 0u64;
            let mut len = 0;
            for (i, row) in rows.by_ref().take(LANES).enumerate() {
                let v = row.get(self.key).ok_or("missing field")?;
                if !v.is_null() {
                    batch[i] = v.as_i64().ok_or("expected integer")?;
                    valid |= 1 << i;
                }
                len += 1;
            }
            if len == 0 {
                break;
            }
            chunks += 1;
            let mut selected = 0u64;
            for (i, &v) in batch.iter().enumerate() {
                selected |= u64::from(v >= bound) << i;
            }
            selected &= valid;
            count += selected.count_ones() as usize;
            if count.saturating_mul(row_bytes) > 192 * 1024 * 1024 {
                return Err("scan materialization exceeds 192 MiB".into());
            }
            while selected != 0 {
                sum += i128::from(batch[selected.trailing_zeros() as usize]);
                selected &= selected - 1;
            }
        }
        let n = t.rows.len();
        let mut scan = Plan::new(
            "Sequential Scan",
            format!("prepared | {chunks} batches | filter + sum fused"),
            n.div_ceil(3),
            n,
            vec![],
        );
        scan.end(true, count, start);
        let total = if count == 0 {
            V::Null
        } else {
            V::from(i64::try_from(sum).map_err(|_| "integer overflow")?)
        };
        let mut plan = Plan::new(
            "Batch Aggregate",
            "COUNT(*) + SUM(INTEGER) | 64 lanes | inclusive time",
            1,
            n,
            vec![scan],
        );
        plan.end(true, 1, start);
        Ok(Relation {
            fields: self.names.clone(),
            rows: vec![vec![
                V::from(i64::try_from(count).map_err(|_| "integer overflow")?),
                total,
            ]],
            plan,
            sorted: None,
        })
    }
}

#[cfg(test)]
mod tests;
