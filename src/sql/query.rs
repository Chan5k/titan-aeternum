//! Binding → physical selection → execution. Plans form trees; runtime
//! counts and times are absent rather than guessed for EXPLAIN.
use super::*;
mod parallel;
pub use parallel::IndexedView;
use parallel::ScanCut;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
mod prepared;
pub(crate) use prepared::ReadPlans;

// Each physical primary index has a single type; range bounds here have
// already passed the same-type guard in choose, so encoded order is exact.
fn tighter(a: Bound<String>, b: Bound<String>, lower: bool) -> Bound<String> {
    match (&a, &b) {
        (Unbounded, _) => b,
        (_, Unbounded) => a,
        (Included(x) | Excluded(x), Included(y) | Excluded(y)) => {
            if x == y {
                if matches!(a, Excluded(_)) {
                    a
                } else {
                    b
                }
            } else if (x > y) == lower {
                a
            } else {
                b
            }
        }
    }
}

#[derive(PartialEq, Eq)]
pub(super) enum Access {
    Sequential,
    Primary(String),
    Unique(usize, String),
    Range(Bound<String>, Bound<String>),
}
impl Access {
    pub fn choose(t: &Table, pred: Option<&Expr>) -> Self {
        Self::choose_n(t, pred, t.rows.len())
    }
    fn choose_n(t: &Table, pred: Option<&Expr>, n: usize) -> Self {
        use Expr::*;
        let Some(Op(op, args)) = pred else {
            return Self::Sequential;
        };
        if op == "and" {
            return args
                .iter()
                .map(|a| Self::choose_n(t, Some(a), n))
                .reduce(|a, b| match (a, b) {
                    (Self::Range(lo, hi), Self::Range(lo2, hi2)) => {
                        Self::Range(tighter(lo, lo2, true), tighter(hi, hi2, false))
                    }
                    (a, b) if a.cost(n) <= b.cost(n) => a,
                    (_, b) => b,
                })
                .unwrap_or(Self::Sequential);
        }
        let (i, v, op) = match &args[..] {
            [Slot(i), Lit(v)] => (i, v, op.as_str()),
            [Lit(v), Slot(i)] => (
                i,
                v,
                match op.as_str() {
                    "<" => ">",
                    "<=" => ">=",
                    ">" => "<",
                    ">=" => "<=",
                    "=" => "=",
                    _ => return Self::Sequential,
                },
            ),
            _ => return Self::Sequential,
        };
        let Some(c) = t.cols.get(*i) else {
            return Self::Sequential;
        };
        if v.is_null()
            || !c.unique
            || !matches!(
                (c.kind, v),
                (Kind::Integer, V::Number(_))
                    | (Kind::Real, V::Number(_))
                    | (Kind::Text, V::String(_))
                    | (Kind::Boolean, V::Bool(_))
                    | (Kind::Uuid, V::Object(_))
            )
        {
            return Self::Sequential;
        }
        if (c.kind == Kind::Integer && !v.is_i64())
            || (c.kind == Kind::Real && v.is_i64())
            || (c.kind == Kind::Uuid && uuid::payload(v).is_none()) {
            return Self::Sequential;
        }
        match (op, c.primary) {
            ("=", true) => Self::Primary(encode(v)),
            ("=", false) => Self::Unique(*i, encode(v)),
            ("<" | "<=" | ">" | ">=", true) if n >= 8 => match op {
                ">" => Self::Range(Excluded(encode(v)), Unbounded),
                ">=" => Self::Range(Included(encode(v)), Unbounded),
                "<" => Self::Range(Unbounded, Excluded(encode(v))),
                _ => Self::Range(Unbounded, Included(encode(v))),
            },
            _ => Self::Sequential,
        }
    }
    fn cost(&self, n: usize) -> usize {
        let seeks = n.max(1).ilog2() as usize + 1;
        match self {
            Self::Sequential => n,
            Self::Primary(_) => seeks,
            Self::Unique(..) => 2 * seeks,
            Self::Range(..) => seeks + n / 3,
        }
    }
    pub fn open<'a>(
        &self,
        t: &'a Table,
    ) -> Box<dyn DoubleEndedIterator<Item = (&'a String, &'a Arc<Row>)> + 'a> {
        match self {
            Self::Sequential => Box::new(t.rows.iter()),
            Self::Primary(k) => Box::new(t.rows.get_key_value(k).into_iter()),
            Self::Unique(i, x) => Box::new(
                t.unique
                    .get(i)
                    .and_then(|index| index.get(x))
                    .and_then(|k| t.rows.get_key_value(k))
                    .into_iter(),
            ),
            Self::Range(lo, hi) => {
                // Contradictory predicates yield no rows. Never call BTreeMap
                // with reversed bounds or two exclusions of the same key.
                if let (Included(x) | Excluded(x), Included(y) | Excluded(y)) = (lo, hi) {
                    if x > y || (x == y && (matches!(lo, Excluded(_)) || matches!(hi, Excluded(_))))
                    {
                        return Box::new(std::iter::empty());
                    }
                }
                Box::new(t.rows.range::<String, _>((lo.as_ref(), hi.as_ref())))
            }
        }
    }
}

struct Plan {
    op: &'static str,
    detail: String,
    estimate: usize,
    // Preserve Phase II's encounter order when a later join chooses its
    // build side, including through views. Do not display this legacy
    // heuristic as the cardinality estimate of a unique-index probe.
    order_weight: usize,
    cost: usize,
    measured: Option<(usize, u64)>,
    children: Vec<Plan>,
}
impl Plan {
    fn new(
        op: &'static str,
        detail: impl Into<String>,
        estimate: usize,
        cost: usize,
        children: Vec<Self>,
    ) -> Self {
        Self {
            op,
            detail: detail.into(),
            estimate: estimate.min(1_000_000_000),
            order_weight: estimate.min(1_000_000_000),
            cost,
            measured: None,
            children,
        }
    }
    fn end(&mut self, active: bool, n: usize, start: Instant) {
        if active {
            self.measured = Some((n, start.elapsed().as_micros() as u64))
        }
    }
    fn emit(&self, parent: Option<usize>, out: &mut Vec<V>) {
        let id = out.len();
        out.push(json!({"id":id,"parent":parent,"operator":self.op,"detail":self.detail,"estimated_rows":self.estimate,
            "estimated_cost":self.cost,"actual_rows":self.measured.map(|x|x.0),"elapsed_us":self.measured.map(|x|x.1)}));
        for child in &self.children {
            child.emit(Some(id), out)
        }
    }
}

struct Relation {
    fields: Fields,
    rows: Vec<Row>,
    plan: Plan,
    sorted: Option<usize>,
}
#[derive(Clone)]
struct Materialized {
    fields: Fields,
    rows: Arc<Vec<Row>>,
    estimate: usize,
    order_weight: usize,
}
type Ctes = BTreeMap<String, Materialized>;
struct Reader<'a> {
    db: &'a Database,
    params: &'a [V],
    active: bool,
    spill: bool,
}

pub(super) fn read(db: &Database, q: Query, params: &[V], mode: Mode) -> R<V> {
    read_with_spill(db, q, params, mode, true)
}

#[cfg(feature = "convergence-typed-one-voter-lab")]
pub(super) fn read_without_spill(db: &Database, q: Query, params: &[V]) -> R<V> {
    read_with_spill(db, q, params, Mode::Run, false)
}

fn read_with_spill(db: &Database, mut q: Query, params: &[V], mode: Mode, spill: bool) -> R<V> {
    let exact = cfg!(feature = "convergence-typed-sql-lab") && typed::read_guard(&mut q, db, params)?;
    let reader = Reader {
        db,
        params,
        active: mode != Mode::Explain,
        spill,
    };
    // Local temporary I/O must not change transaction success on a replica.
    // Retry an immutable snapshot in memory after a failed spill; return no
    // unverified bytes from the failed sort and mark the retry in the plan.
    let r = match reader.execute(q.clone(), &Ctes::new()) {
        Err(err) if spill && err.starts_with("sort run I/O:") => {
            let mut r = Reader {
                spill: false,
                ..reader
            }
            .execute(q, &Ctes::new())?;
            r.plan
                .detail
                .push_str(" | in-memory retry after temporary sort I/O failure");
            r
        }
        result => result?,
    };
    result_json_typed(r, mode, exact)
}

fn result_json(r: Relation, mode: Mode) -> R<V> {
    result_json_typed(r, mode, false)
}

fn result_json_typed(mut r: Relation, mode: Mode, exact: bool) -> R<V> {
    let mut plan = Vec::new();
    r.plan.emit(None, &mut plan);
    let columns: Vec<V> = r.fields.into_iter().map(|c| V::String(c.1)).collect();
    let mut result = json!({"columns":[],"rows":[],"affected":0});
    result["plan"] = V::Array(plan);
    if mode == Mode::Run {
        result["columns"] = V::Array(columns);
        if exact {
            for v in r.rows.iter_mut().flatten().filter(|v| v.is_object()) {
                uuid::wire(v);
                decimal::wire(v);
            }
        }
        result["rows"] = V::Array(r.rows.into_iter().map(V::Array).collect());
    }
    Ok(result)
}

fn grouped(e: &Expr) -> bool {
    match e {
        Expr::Agg(..) => true,
        Expr::Op(_, args) => args.iter().any(grouped),
        Expr::Set(a, _) => grouped(a),
        _ => false,
    }
}
fn valid_group(e: &Expr, keys: &[Expr]) -> bool {
    if keys.contains(e) {
        return true;
    }
    match e {
        Expr::Agg(..) | Expr::Lit(_) => true,
        Expr::Op(_, args) => args.iter().all(|a| valid_group(a, keys)),
        Expr::Set(a, _) => valid_group(a, keys),
        _ => false,
    }
}
fn visit(e: &Expr, used: &mut BTreeSet<usize>) {
    match e {
        Expr::Slot(i) => {
            used.insert(*i);
        }
        Expr::Op(_, args) => {
            for a in args {
                visit(a, used)
            }
        }
        Expr::Agg(_, a) | Expr::Set(a, _) => visit(a, used),
        _ => (),
    }
}

fn remap(e: &mut Expr, f: &impl Fn(usize) -> usize) {
    match e {
        Expr::Slot(i) => *i = f(*i),
        Expr::Op(_, args) => {
            for a in args {
                remap(a, f)
            }
        }
        Expr::Agg(_, a) | Expr::Set(a, _) => remap(a, f),
        _ => (),
    }
}

/// Keep only conditions referencing this relation. Callers must never
/// push a right-hand condition below LEFT JOIN null extension.
fn local_filter(e: &Expr, base: usize, width: usize) -> Option<Expr> {
    if let Expr::Op(op, args) = e {
        if op == "and" {
            return args
                .iter()
                .filter_map(|a| local_filter(a, base, width))
                .reduce(|a, b| Expr::Op("and".into(), vec![a, b]));
        }
    }
    let mut used = BTreeSet::new();
    visit(e, &mut used);
    if used.iter().all(|i| *i >= base && *i < base + width) {
        let mut local = e.clone();
        remap(&mut local, &|i| i - base);
        Some(local)
    } else {
        None
    }
}

/// Greedy connected join order. Nodes carry estimated post-filter rows;
/// edges retain the original ON expression index. A chain of simple inner
/// equijoins forms a tree since each new source references a previous one.
/// Non-equality joins and outer joins keep their syntactic order.
fn join_order(from: &[From], starts: &[usize], estimates: &[usize]) -> Vec<(usize, usize)> {
    let original: Vec<_> = (0..from.len()).map(|i| (i, i)).collect();
    if from.len() < 3 || from.iter().any(|f| f.left) {
        return original;
    }
    let mut edges = Vec::new();
    for (i, f) in from.iter().enumerate().skip(1) {
        let Some((x, _)) = f.on.as_ref().and_then(|e| equi(e, starts[i])) else {
            return original;
        };
        let j = starts.partition_point(|start| *start <= x) - 1;
        edges.push((j, i));
    }
    let mut seen = vec![false; from.len()];
    let first = estimates
        .iter()
        .enumerate()
        .min_by_key(|(_, n)| **n)
        .map(|p| p.0)
        .unwrap_or(0);
    seen[first] = true;
    let mut result = vec![(first, 0)];
    while result.len() < from.len() {
        let next = edges
            .iter()
            .filter_map(|&(a, b)| {
                if seen[a] == seen[b] {
                    None
                } else {
                    Some((if seen[a] { b } else { a }, b))
                }
            })
            .min_by_key(|&(table, edge)| (estimates[table], edge));
        let Some((table, edge)) = next else {
            return original;
        };
        result.push((table, edge));
        seen[table] = true;
    }
    result
}

enum Input<'a> {
    Base(&'a Table),
    View(Materialized),
}
#[derive(Clone, Copy)]
struct OrderedWindow {
    descending: bool,
    matches: usize,
}

struct ScanOptions<'a> {
    active: bool,
    window: Option<OrderedWindow>,
    cut: Option<ScanCut<'a>>,
}

impl Input<'_> {
    fn scan(
        self,
        alias: &str,
        pred: Option<&Expr>,
        used: &BTreeSet<usize>,
        offset: usize,
        scan: ScanOptions<'_>,
    ) -> R<Relation> {
        let start = Instant::now();
        let ScanOptions { active, window, cut } = scan;
        let (fields, ordered, n) = match &self {
            Self::Base(t) => (t.fields(alias), t.pk(), cut.map_or(t.rows.len(), |c| c.n)),
            Self::View(v) => (v.fields.clone(), None, v.estimate),
        };
        let access = match &self {
            Self::Base(t) => Access::choose_n(t, pred, n),
            _ => Access::Sequential,
        };
        let (op, est) = match &access {
            Access::Primary(_) => ("Primary Key Index Scan", n.min(1)),
            Access::Unique(..) => ("Unique Index Scan", n.min(1)),
            Access::Range(..) => ("Index Range Scan", n.div_ceil(3)),
            Access::Sequential => (
                "Sequential Scan",
                if pred.is_some() { n.div_ceil(3) } else { n },
            ),
        };
        let needed: Vec<_> = (0..fields.len())
            .filter(|i| used.contains(&(i + offset)))
            .collect();
        let mut plan = Plan::new(
            op,
            format!(
                "{alias} | {} of {} fields{}",
                needed.len(),
                fields.len(),
                if pred.is_some() {
                    " | filter pushed"
                } else {
                    ""
                }
            ),
            est,
            access.cost(n),
            vec![],
        );
        if let Self::View(v) = &self {
            plan.order_weight = if pred.is_some() {
                v.order_weight.div_ceil(3)
            } else {
                v.order_weight
            };
        }
        if let Some(w) = window {
            plan.estimate = plan.estimate.min(w.matches);
            plan.order_weight = plan.estimate;
            plan.detail.push_str(if w.descending {
                " | PK DESC"
            } else {
                " | PK ASC"
            });
            if w.matches != usize::MAX {
                plan.detail
                    .push_str(&format!(" | stop after {} matches", w.matches));
            }
        }
        let mut rows = Vec::new();
        if active {
            let mut bytes = 0usize;
            let mut append = |row: &Row| -> R<usize> {
                if passes(pred, row, None)? {
                    // Preserve slot numbers, but never clone discarded values.
                    let mut out = vec![V::Null; fields.len()];
                    for i in &needed {
                        out[*i] = row[*i].clone()
                    }
                    bytes = bytes.saturating_add(sort::size(&out));
                    if bytes > 192 * 1024 * 1024 {
                        return Err("scan materialization exceeds 192 MiB".into());
                    }
                    rows.push(out)
                }
                Ok(rows.len())
            };
            match self {
                Self::Base(t) => {
                    let descending = window.is_some_and(|w| w.descending);
                    let cap = window.map_or(usize::MAX, |w| w.matches);
                    if let Some(cut) = cut {
                        cut.scan(&access, descending, cap, &mut append)?;
                    } else if cap > 0 {
                        let mut iter = access.open(t);
                        while let Some((_, r)) = if descending {
                            iter.next_back()
                        } else {
                            iter.next()
                        } {
                            if append(r)? >= cap {
                                break;
                            }
                        }
                    }
                }
                Self::View(v) => {
                    for r in v.rows.iter() {
                        append(r)?;
                    }
                }
            }
        }
        plan.end(active, rows.len(), start);
        Ok(Relation {
            fields,
            rows,
            plan,
            sorted: if window.is_some_and(|w| w.descending) {
                None
            } else {
                ordered
            },
        })
    }
}

fn lookup(e: &mut Expr, cols: &[(String, String)], params: &[V], default: usize) -> R<usize> {
    bind(e, cols, params, false)?;
    let value = eval(e, &[], None)?;
    if value.is_null() {
        return Ok(default);
    }
    value
        .as_u64()
        .and_then(|u| usize::try_from(u).ok())
        .ok_or("expected nonnegative integer for LIMIT/OFFSET".into())
}

impl Reader<'_> {
    fn lower(&self, e: &mut Expr, ctes: &Ctes, parts: &mut Vec<Plan>) -> R<()> {
        use Expr::*;
        match e {
            Sub(q) | In(_, q) => {
                let sq = self.execute((**q).clone(), ctes)?;
                if sq.fields.len() != 1 {
                    return Err("subquery must yield one column".into());
                }
                parts.push(sq.plan);
                let mut values = sq.rows.into_iter().map(|mut row| row.remove(0));
                if let In(x, _) = e {
                    self.lower(x, ctes, parts)?;
                    *e = Set(x.clone(), values.collect())
                } else {
                    let val = values.next().unwrap_or(V::Null);
                    if values.next().is_some() {
                        return Err("scalar subquery returned multiple rows".into());
                    }
                    *e = Lit(val)
                }
            }
            Op(_, args) => {
                for x in args {
                    self.lower(x, ctes, parts)?
                }
            }
            Agg(_, a) => self.lower(a, ctes, parts)?,
            _ => (),
        }
        Ok(())
    }

    fn execute(&self, q: Query, outer: &Ctes) -> R<Relation> {
        self.execute_cut(q, outer, None)
    }

    fn execute_cut(&self, mut q: Query, outer: &Ctes, cut: Option<ScanCut<'_>>) -> R<Relation> {
        let mut parts = Vec::new();
        let mut ctes = outer.clone();
        let mut local = BTreeSet::new();
        for (name, child) in std::mem::take(&mut q.ctes) {
            if !local.insert(name.clone()) {
                return Err("duplicate CTE".into());
            }
            let r = self.execute(child, &ctes)?;
            ctes.insert(
                name,
                Materialized {
                    fields: r.fields,
                    rows: Arc::new(r.rows),
                    estimate: r.plan.estimate,
                    order_weight: r.plan.order_weight,
                },
            );
            parts.push(r.plan)
        }

        // Logical binding: freeze original column positions before selecting
        // access paths. Every ON clause sees only tables already in scope.
        let mut fields = Vec::new();
        let mut inputs = Vec::new();
        let mut aliases = BTreeSet::new();
        if q.from.len() > 16 || q.fields.len() > 512 {
            return Err("query width limit".into());
        }
        for source in &mut q.from {
            if !aliases.insert(source.alias.clone()) {
                return Err("duplicate table alias".into());
            }
            let mut inp = match &source.source {
                Source::Table(name) => match ctes.get(name) {
                    Some(v) => Input::View(v.clone()),
                    None => Input::Base(self.db.table(name)?),
                },
                Source::Derived(child) => {
                    let r = self.execute((**child).clone(), &ctes)?;
                    let estimate = r.plan.estimate;
                    let order_weight = r.plan.order_weight;
                    parts.push(r.plan);
                    Input::View(Materialized {
                        fields: r.fields,
                        rows: Arc::new(r.rows),
                        estimate,
                        order_weight,
                    })
                }
            };
            let offset = fields.len();
            match &mut inp {
                Input::Base(t) => fields.extend(t.fields(&source.alias)),
                Input::View(v) => {
                    for (a, _) in &mut v.fields {
                        *a = source.alias.clone()
                    }
                    fields.extend(v.fields.clone())
                }
            }
            if let Some(on) = &mut source.on {
                self.lower(on, &ctes, &mut parts)?;
                bind(on, &fields, self.params, false)?
            }
            inputs.push((inp, offset));
        }
        let mut projection = Vec::new();
        let mut names = Vec::new();
        for (mut e, alias) in std::mem::take(&mut q.fields) {
            if let Expr::Star(table) = e {
                if alias.is_some() {
                    return Err("wildcard cannot be aliased".into());
                }
                let before = projection.len();
                for (i, (t, n)) in fields.iter().enumerate() {
                    if table.as_ref().is_none_or(|a| a == t) {
                        names.push((String::new(), n.clone()));
                        projection.push(Expr::Slot(i))
                    }
                }
                if projection.len() == before {
                    return Err("wildcard requires matching source".into());
                }
            } else {
                let name = alias.unwrap_or_else(|| match &e {
                    Expr::Col(_, n) | Expr::Agg(n, _) => n.clone(),
                    _ => format!("expr{}", projection.len() + 1),
                });
                self.lower(&mut e, &ctes, &mut parts)?;
                bind(&mut e, &fields, self.params, true)?;
                projection.push(e);
                names.push((String::new(), name));
            }
        }
        if projection.len() > 1024 {
            return Err("too many result columns".into());
        }
        if let Some(e) = &mut q.filter {
            self.lower(e, &ctes, &mut parts)?;
            bind(e, &fields, self.params, false)?;
        }
        // PostgreSQL resolves GROUP BY against input names before output
        // aliases; ORDER BY deliberately gives aliases precedence instead.
        for e in &mut q.group {
            let item = match &*e {
                Expr::Lit(v) if v.is_i64() => {
                    let i = v
                        .as_u64()
                        .and_then(|n| n.checked_sub(1))
                        .and_then(|n| projection.get(n as usize))
                        .ok_or("invalid GROUP BY ordinal")?;
                    Some(i)
                }
                Expr::Col(None, n) if !fields.iter().any(|(_, field)| field == n) => {
                    let mut keys = names
                        .iter()
                        .enumerate()
                        .filter(|(_, (_, alias))| alias == n);
                    let first = keys.next().map(|(i, _)| &projection[i]);
                    if keys.next().is_some() {
                        return Err("ambiguous GROUP BY alias".into());
                    }
                    first
                }
                _ => None,
            };
            if let Some(item) = item {
                if grouped(item) {
                    return Err("aggregate in GROUP BY".into());
                }
                *e = item.clone();
                continue;
            }
            self.lower(e, &ctes, &mut parts)?;
            bind(e, &fields, self.params, false)?
        }
        if let Some(e) = &mut q.having {
            self.lower(e, &ctes, &mut parts)?;
            bind(e, &fields, self.params, true)?
        }
        for (e, _) in &mut q.order {
            if let Expr::Col(None, n) = e {
                let mut matching = names.iter().enumerate().filter(|(_, (_, name))| name == n);
                if let Some((i, _)) = matching.next() {
                    if matching.next().is_some() {
                        return Err("ambiguous ORDER BY alias".into());
                    }
                    *e = projection[i].clone();
                    continue;
                }
            }
            if let Expr::Lit(v) = e {
                if v.as_i64().is_some_and(|n| n < 0) {
                    return Err("invalid ORDER BY ordinal".into());
                }
                if let Some(n) = v.as_u64() {
                    *e = n
                        .checked_sub(1)
                        .and_then(|i| projection.get(i as usize))
                        .ok_or("invalid ORDER BY ordinal")?
                        .clone();
                    continue;
                }
            }
            self.lower(e, &ctes, &mut parts)?;
            bind(e, &fields, self.params, true)?
        }
        if q.distinct && q.order.iter().any(|(key, _)| !projection.contains(key)) {
            return Err("ORDER BY expressions must appear in SELECT DISTINCT list".into());
        }
        let items = projection
            .iter()
            .chain(q.having.iter())
            .chain(q.order.iter().map(|(e, _)| e));
        let agg = !q.group.is_empty() || q.having.is_some() || items.clone().any(grouped);
        if agg && !items.clone().all(|a| valid_group(a, &q.group)) {
            return Err("selected expression is not grouped or aggregated".into());
        }
        let mut used = BTreeSet::new();
        for e in items
            .chain(&q.group)
            .chain(&q.filter)
            .chain(q.from.iter().filter_map(|s| s.on.as_ref()))
        {
            visit(e, &mut used)
        }
        let limit = match &mut q.limit {
            Some(e) => lookup(e, &[], self.params, usize::MAX)?,
            None => usize::MAX,
        };
        let offset = match &mut q.offset {
            Some(e) => lookup(e, &[], self.params, 0)?,
            None => 0,
        };
        // Only a plain, unfiltered base table, with all outputs supported.
        // Never bypass another physical operator or discard a subplan.
        if agg
            && !q.distinct
            && q.group.is_empty()
            && q.having.is_none()
            && q.filter.is_none()
            && q.order.is_empty()
            && q.limit.is_none()
            && q.offset.is_none()
            && parts.is_empty()
            && ctes.is_empty()
        {
            if let [(Input::Base(t), 0)] = inputs.as_slice() {
                let source = &q.from[0];
                if source.on.is_none() && !source.left {
                    if let Some(folds) = ScalarFold::choose(t, &projection) {
                        return stream_scalar(t, &source.alias, folds, names, self.active);
                    }
                }
            }
        }
        // A base table is physically sorted by its unique, non-null PK.
        // LIMIT applies to *accepted* rows, never raw index candidates.
        // No sort elimination through joins, GROUP, DISTINCT or derived tables.
        let window = match (inputs.as_slice(), q.order.as_slice()) {
            ([(Input::Base(t), _)], [(Expr::Slot(i), desc)])
                if !agg && !q.distinct && t.pk() == Some(*i) =>
            {
                Some(OrderedWindow {
                    descending: *desc,
                    matches: if limit == 0 {
                        0
                    } else {
                        limit.saturating_add(offset)
                    },
                })
            }
            _ => None,
        };
        if window.is_some() {
            q.order.clear();
        }
        let mut relation = None;
        let starts: Vec<_> = inputs.iter().map(|(_, base)| *base).collect();
        let all_inner = q.from.iter().all(|src| !src.left);
        let mut estimates = Vec::new();
        let mut pending: Vec<_> = inputs
            .into_iter()
            .map(|(input, base)| {
                let width = match &input {
                    Input::Base(t) => t.cols.len(),
                    Input::View(v) => v.fields.len(),
                };
                let filter = if all_inner || base == 0 {
                    q.filter.as_ref().and_then(|e| local_filter(e, base, width))
                } else {
                    None
                };
                let est = match &input {
                    Input::Base(t) => match Access::choose(t, filter.as_ref()) {
                        Access::Primary(_) | Access::Unique(..) => t.rows.len().min(1),
                        _ if filter.is_some() => t.rows.len().div_ceil(3),
                        _ => t.rows.len(),
                    },
                    Input::View(v) => v.order_weight,
                };
                estimates.push(est);
                Some((input, base, filter))
            })
            .collect();
        let order = join_order(&q.from, &starts, &estimates);
        // Keep SELECT * and all output names in logical order by translating
        // bound column slots instead of reshuffling materialized join results.
        if order.iter().enumerate().any(|(i, (t, _))| i != *t) {
            let mut slots = vec![0; fields.len()];
            let mut k = 0;
            for &(i, _) in &order {
                let end = starts.get(i + 1).copied().unwrap_or(fields.len());
                for slot in &mut slots[starts[i]..end] {
                    *slot = k;
                    k += 1
                }
            }
            for e in projection
                .iter_mut()
                .chain(&mut q.filter)
                .chain(&mut q.group)
                .chain(&mut q.having)
                .chain(q.order.iter_mut().map(|(e, _)| e))
                .chain(q.from.iter_mut().filter_map(|s| s.on.as_mut()))
            {
                remap(e, &|i| slots[i])
            }
        }
        for (table, edge) in order {
            let (input, base, filter) = pending[table].take().ok_or("repeated join source")?;
            let alias = &q.from[table].alias;
            let scan = |input: Input<'_>| {
                input.scan(
                    alias,
                    filter.as_ref(),
                    &used,
                    base,
                    ScanOptions { active: self.active, window, cut },
                )
            };
            relation = Some(if let Some(prev) = relation {
                let source = &q.from[edge];
                let on = source.on.as_ref().ok_or("missing join predicate")?;
                if let (Input::Base(t), None) = (&input, &filter) {
                    let (probe, why) = choose_probe(&prev, t, on, self.active);
                    let mut joined = match probe {
                        Some(probe) => {
                            let needed = (0..t.cols.len())
                                .filter(|i| used.contains(&(i + base)))
                                .collect();
                            probe.execute(prev, t, alias, needed, source.left, self.active)?
                        }
                        None => join(prev, scan(input)?, on, source.left, self.active)?,
                    };
                    joined.plan.detail.push_str(&why);
                    joined
                } else {
                    join(prev, scan(input)?, on, source.left, self.active)?
                }
            } else {
                scan(input)?
            });
        }
        let mut r = relation.unwrap_or_else(|| {
            let start = Instant::now();
            let mut plan = Plan::new("One Row", "literal source", 1, 1, vec![]);
            plan.end(self.active, 1, start);
            Relation {
                fields: vec![],
                rows: if self.active { vec![vec![]] } else { vec![] },
                plan,
                sorted: None,
            }
        });
        if q.filter.is_some() && q.from.len() != 1 {
            let start = Instant::now();
            let mut rows = Vec::new();
            for row in r.rows {
                if passes(q.filter.as_ref(), &row, None)? {
                    rows.push(row)
                }
            }
            let est = r.plan.estimate;
            r.plan = Plan::new("Filter", "WHERE", est.div_ceil(3), est, vec![r.plan]);
            r.plan.order_weight = r.plan.children[0].order_weight.div_ceil(3);
            r.plan.end(self.active, rows.len(), start);
            r.rows = rows
        }
        let mut result = project(r, &q, projection, names, agg, self.active, self.spill)?;
        if q.limit.is_some() || q.offset.is_some() {
            let start = Instant::now();
            let out = result
                .rows
                .into_iter()
                .skip(offset)
                .take(limit)
                .collect::<Vec<_>>();
            let est = result.plan.estimate.saturating_sub(offset).min(limit);
            result.plan = Plan::new(
                "Limit",
                format!("offset {offset}"),
                est,
                est,
                vec![result.plan],
            );
            result.plan.order_weight = result.plan.children[0]
                .order_weight
                .saturating_sub(offset)
                .min(limit);
            result.plan.end(self.active, out.len(), start);
            result.rows = out
        }
        result.plan.children.extend(parts);
        Ok(result)
    }
}

/// A scalar group needs only one state per output expression. Bind first:
/// aliases, object visibility and illegal aggregate nesting must be checked
/// by the same binder as the general materializing plan.
enum ScalarFold {
    CountAll,
    Count { slot: usize, seen: usize },
    Sum { slot: usize, total: Option<i128> },
}

impl ScalarFold {
    fn choose(t: &Table, projection: &[Expr]) -> Option<Vec<Self>> {
        let folds = projection
            .iter()
            .map(|e| {
                let Expr::Agg(fun, arg) = e else { return None };
                match (fun.as_str(), &**arg) {
                    ("count", Expr::Star(None)) => Some(Self::CountAll),
                    ("count", Expr::Slot(i)) => Some(Self::Count { slot: *i, seen: 0 }),
                    ("sum", Expr::Slot(i)) if t.cols.get(*i)?.kind == Kind::Integer => {
                        Some(Self::Sum {
                            slot: *i,
                            total: None,
                        })
                    }
                    _ => None,
                }
            })
            .collect::<Option<Vec<_>>>()?;
        // Retain the existing small single-expression plan for bounded
        // projections. Multiple aggregates benefit from sharing a single
        // traversal even on small tables. Never estimate TEXT by slot size.
        if let [fold] = &folds[..] {
            let variable =
                matches!(fold, Self::Count { slot, .. } if t.cols.get(*slot)?.kind == Kind::Text);
            if !variable
                && t.rows
                    .len()
                    .saturating_mul(sort::size(&vec![V::Null; t.cols.len()]))
                    <= 64 * 1024
            {
                return None;
            }
        }
        Some(folds)
    }

    fn observe(&mut self, row: &[V]) -> R<()> {
        match self {
            Self::CountAll => (), // shared measured row count
            Self::Count { slot, seen } => {
                if !row.get(*slot).ok_or("missing field")?.is_null() {
                    *seen += 1;
                }
            }
            Self::Sum { slot, total } => {
                let value = row.get(*slot).ok_or("missing field")?;
                if !value.is_null() {
                    // As in eval::aggregate, usize::MAX signed i64 inputs fit
                    // in i128. Only the final total must fit SQL INTEGER.
                    *total.get_or_insert(0) +=
                        i128::from(value.as_i64().ok_or("expected integer")?);
                }
            }
        }
        Ok(())
    }

    fn finish(self, rows: usize) -> R<V> {
        let value = match self {
            Self::CountAll => rows as i128,
            Self::Count { seen, .. } => seen as i128,
            Self::Sum { total: Some(n), .. } => n,
            Self::Sum { total: None, .. } => return Ok(V::Null),
        };
        i64::try_from(value)
            .map(V::from)
            .map_err(|_| "integer overflow".into())
    }
}

fn stream_scalar(
    t: &Table,
    alias: &str,
    mut folds: Vec<ScalarFold>,
    fields: Fields,
    active: bool,
) -> R<Relation> {
    let n = t.rows.len();
    let mut scan = Plan::new(
        "Sequential Scan",
        format!("{alias} | borrowed rows | includes fused folds"),
        n,
        n,
        vec![],
    );
    let start = Instant::now();
    let mut observed = 0;
    if active {
        for row in t.rows.values() {
            for fold in &mut folds {
                fold.observe(row)?;
            }
            observed += 1;
        }
    }
    scan.end(active, observed, start);
    let mut plan = Plan::new(
        "Streaming Aggregate",
        format!("{} scalar folds | one pass | inclusive time", folds.len()),
        1,
        n.saturating_mul(folds.len()),
        vec![scan],
    );
    let rows = if active {
        vec![folds
            .into_iter()
            .map(|fold| fold.finish(observed))
            .collect::<R<Row>>()?]
    } else {
        Vec::new()
    };
    plan.end(active, rows.len(), start);
    Ok(Relation {
        fields,
        rows,
        plan,
        sorted: None,
    })
}

/// A hash table gives O(n) expected grouping. A separate vector preserves
/// encounter order; randomized hash seeds never influence replicated results.
fn project(
    r: Relation,
    q: &Query,
    select: Vec<Expr>,
    fields: Fields,
    agg: bool,
    active: bool,
    spill: bool,
) -> R<Relation> {
    let mut plan = r.plan;
    let mut output = sort::SortBuffer::new(q.order.iter().map(|(_, rev)| *rev).collect(), spill);
    let mut distinct = BTreeSet::new();
    let mut emit = |row: &[V], group: Option<&[Row]>| -> R<()> {
        if !passes(q.having.as_ref(), row, group)? {
            return Ok(());
        }
        let result = select
            .iter()
            .map(|e| eval(e, row, group))
            .collect::<R<Row>>()?;
        if q.distinct && !distinct.insert(result.iter().map(encode).collect::<Vec<_>>()) {
            return Ok(());
        }
        let keys = q
            .order
            .iter()
            .map(|(e, _)| eval(e, row, group))
            .collect::<R<Row>>()?;
        output.push(keys, result)
    };
    let start = Instant::now();
    if agg {
        let mut groups = Vec::<Vec<Row>>::new();
        if q.group.is_empty() {
            groups.push(r.rows)
        } else {
            let mut buckets = HashMap::<Vec<String>, usize>::new();
            for row in r.rows {
                let key = q
                    .group
                    .iter()
                    .map(|e| eval(e, &row, None).map(|v| encode(&v)))
                    .collect::<R<Vec<_>>>()?;
                let id = *buckets.entry(key).or_insert_with(|| {
                    groups.push(Vec::new());
                    groups.len() - 1
                });
                groups[id].push(row);
            }
        }
        let group_size = |n: usize| {
            if q.group.is_empty() {
                1
            } else {
                (n as f64).sqrt().ceil() as usize
            }
        };
        let est = group_size(plan.estimate);
        plan = Plan::new(
            "Hash Aggregate",
            format!(
                "{} grouping keys{}",
                q.group.len(),
                if q.having.is_some() { " | HAVING" } else { "" }
            ),
            est,
            plan.estimate,
            vec![plan],
        );
        plan.order_weight = group_size(plan.children[0].order_weight);
        if active {
            for group in groups {
                emit(group.first().map_or(&[], Vec::as_slice), Some(&group))?
            }
        }
    } else {
        plan = Plan::new(
            "Project",
            format!("{} fields", fields.len()),
            plan.estimate,
            plan.estimate,
            vec![plan],
        );
        plan.order_weight = plan.children[0].order_weight;
        for row in r.rows {
            emit(&row, None)?
        }
    }
    plan.end(active, output.len(), start);
    let start = Instant::now();
    let (rows, runs) = output.finish()?;
    if !q.order.is_empty() {
        let n = plan.estimate;
        let op = if runs > 0 {
            "External Merge Sort"
        } else {
            "Sort"
        };
        plan = Plan::new(
            op,
            format!("{} keys | {} spill runs", q.order.len(), runs),
            n,
            n * (1 + n.max(1).ilog2() as usize),
            vec![plan],
        );
        plan.order_weight = plan.children[0].order_weight;
        plan.end(active, rows.len(), start)
    }
    Ok(Relation {
        fields,
        rows,
        plan,
        sorted: None,
    })
}

fn equi(e: &Expr, width: usize) -> Option<(usize, usize)> {
    if let Expr::Op(op, args) = e {
        if op == "=" {
            if let [Expr::Slot(a), Expr::Slot(b)] = &args[..] {
                if *a < width && *b >= width {
                    return Some((*a, *b - width));
                }
                if *b < width && *a >= width {
                    return Some((*b, *a - width));
                }
            }
        }
    }
    None
}

fn join_key(v: &V) -> String {
    // Canonicalize integral reals for cross-type numeric join probes.
    if v.is_f64() {
        if let Some(f) = v.as_f64() {
            let i = f as i64;
            if cmp(v, &V::from(i)) == Ok(Ordering::Equal) {
                return encode(&V::from(i));
            }
        }
    }
    encode(v)
}

// The baseline hash join builds on the left when it is smaller, and
// consequently emits in *right* scan order. Keep that order for stable
// ties, unordered LIMIT and even floating-point aggregation. Never use a
// wall clock or a machine-local counter to select a replicated plan.
fn join_shape(
    keys: Option<(usize, usize)>,
    a: usize,
    b: usize,
    sorted_l: Option<usize>,
    sorted_r: Option<usize>,
    left: bool,
) -> (bool, bool, bool) {
    let merge = keys.is_some_and(|(x, y)| sorted_l == Some(x) && sorted_r == Some(y));
    let use_hash = keys.is_some() && !merge && a.saturating_mul(b) > (a + b) * 2;
    (merge, use_hash, use_hash && !left && a < b)
}

fn push_join(out: &mut Vec<Row>, bytes: &mut usize, row: Row) -> R<()> {
    *bytes = bytes.saturating_add(sort::size(&row));
    if *bytes > 192 * 1024 * 1024
        || out.len() >= 500_000
        || out.len().saturating_mul(row.len()) > 10_000_000
    {
        return Err("join output budget exceeded".into());
    }
    out.push(row);
    Ok(())
}

struct Probe {
    x: usize,
    y: usize,
    cost: usize,
}

// A rewind-free decision at the boundary between the materialized left
// input and an unopened right base table. Only unfiltered unique indexes
// qualify: a right filter may raise on an unprobed row. Mixed numeric
// comparisons need the ordinary comparison path (1 and 1.0 encode
// differently); do not infer a key type from just the first row.
fn choose_probe(l: &Relation, t: &Table, on: &Expr, active: bool) -> (Option<Probe>, String) {
    let Some((x, y)) = equi(on, l.fields.len()) else {
        return (None, String::new());
    };
    let col = &t.cols[y];
    if !col.unique {
        return (None, String::new());
    }
    let n = t.rows.len();
    let seeks = if col.primary { 1 } else { 2 };
    let seek_cost = seeks * (1 + n.max(1).ilog2() as usize);
    let prefix = if active { "observed" } else { "estimated" };
    let rows = if active {
        l.rows.len()
    } else {
        l.plan.estimate
    };
    let cost = rows.saturating_mul(seek_cost);
    const MAX_PROBES: usize = 8192;
    let mut why = format!(
        " | adaptive: {prefix} left {rows}, estimated {} | probe cost {cost}, scan {n}",
        l.plan.estimate
    );
    if rows > MAX_PROBES || cost >= n {
        why.push_str(if rows > MAX_PROBES {
            " | probe cap exceeded"
        } else {
            " | scan preferred"
        });
        return (None, why);
    }
    if active
        && l.rows.iter().any(|r| {
            let v = &r[x];
            !v.is_null()
                && !match col.kind {
                    Kind::Integer => v.is_i64(),
                    Kind::Real => v.is_f64(),
                    Kind::Text => v.is_string(),
                    Kind::Boolean => v.is_boolean(),
                    Kind::Numeric38x12 => false, // no exact-decimal index is supported
                    Kind::Uuid => uuid::payload(v).is_some(),
                }
        })
    {
        why.push_str(" | incompatible index encoding");
        return (None, why);
    }
    why.push_str(if active {
        " | probe preferred"
    } else {
        " | provisional; cardinality and type guarded at runtime"
    });
    (Some(Probe { x, y, cost }), why)
}

impl Probe {
    fn execute(
        self,
        mut l: Relation,
        table: &Table,
        alias: &str,
        needed: Vec<usize>,
        left: bool,
        active: bool,
    ) -> R<Relation> {
        let start = Instant::now();
        let Probe { x, y, cost } = self;
        let a = if active {
            l.rows.len()
        } else {
            l.plan.estimate
        };
        let b = table.rows.len();
        let order_weight = l.plan.order_weight.max(b).min(1_000_000_000);
        let (_, _, right_order) = join_shape(
            Some((x, y)),
            l.plan.order_weight,
            b.min(1_000_000_000),
            l.sorted,
            table.pk(),
            left,
        );
        let primary = table.cols[y].primary;
        let mut scan = Plan::new(
            if primary {
                "Primary Key Index Probe"
            } else {
                "Unique Index Probe"
            },
            format!(
                "{alias} | {} | {} of {} fields",
                table.cols[y].name,
                needed.len(),
                table.cols.len()
            ),
            a,
            cost,
            vec![],
        );
        let mut hits = Vec::new();
        if active {
            let mut probes = 0;
            let mut matched = 0;
            for lhs in &l.rows {
                let key = &lhs[x];
                let hit = if key.is_null() {
                    None
                } else {
                    probes += 1;
                    let encoded = encode(key);
                    if primary {
                        table.rows.get_key_value(&encoded)
                    } else {
                        table
                            .unique
                            .get(&y)
                            .and_then(|idx| idx.get(&encoded))
                            .and_then(|pk| table.rows.get_key_value(pk))
                    }
                };
                if let Some((pk, rhs)) = hit {
                    matched += 1;
                    hits.push((Some(pk), lhs, Some(rhs)))
                } else if left {
                    hits.push((None, lhs, None))
                }
            }
            scan.end(true, matched, start);
            scan.detail.push_str(&format!(
                " | {probes} probes, {matched} hits (including repeats)"
            ));
            if right_order {
                // Stable across repeated outer keys; the right unique lookup
                // has at most one matching row per non-NULL input.
                hits.sort_by_key(|(pk, _, _)| *pk);
            }
        }
        let mut rows = Vec::with_capacity(hits.len());
        let mut bytes = 0;
        for (_, lhs, rhs) in hits {
            let mut row = lhs.clone();
            row.resize(lhs.len() + table.cols.len(), V::Null);
            if let Some(rhs) = rhs {
                for &i in &needed {
                    row[lhs.len() + i] = rhs[i].clone();
                }
            }
            push_join(&mut rows, &mut bytes, row)?;
        }
        let mut plan = Plan::new(
            "Index Nested Loop Join",
            format!(
                "{} | stable {} order",
                if left { "LEFT" } else { "INNER" },
                if right_order { "RHS" } else { "LHS" }
            ),
            // One RHS match at most per input key, exact for LEFT.
            a,
            cost.saturating_add(a),
            vec![l.plan, scan],
        );
        plan.order_weight = order_weight;
        plan.end(active, rows.len(), start);
        l.fields.extend(table.fields(alias));
        Ok(Relation {
            fields: l.fields,
            rows,
            plan,
            sorted: None,
        })
    }
}
fn join(mut l: Relation, r: Relation, on: &Expr, left: bool, active: bool) -> R<Relation> {
    let start = Instant::now();
    let mut out = Vec::new();
    let keys = equi(on, l.fields.len());
    let a = l.plan.estimate;
    let b = r.plan.estimate;
    let pairs = a.saturating_mul(b);
    let (wa, wb) = (l.plan.order_weight, r.plan.order_weight);
    let (merge, use_hash, swap) = join_shape(keys, wa, wb, l.sorted, r.sorted, left);
    let (operator, cost) = if merge {
        ("Sort Merge Join", a + b)
    } else if use_hash {
        ("Hash Join", 2 * (a + b))
    } else {
        ("Nested Loop Join", pairs)
    };
    let estimate = |x: usize, y: usize| {
        if keys.is_some() {
            x.max(y)
        } else {
            x.saturating_mul(y) / 3
        }
    };
    let mut plan = Plan::new(
        operator,
        format!(
            "{}{}",
            if left { "LEFT" } else { "INNER" },
            if swap {
                " | build left"
            } else if use_hash {
                " | build right"
            } else {
                ""
            }
        ),
        estimate(a, b),
        cost,
        vec![l.plan, r.plan],
    );
    plan.order_weight = estimate(wa, wb).min(1_000_000_000);
    let nulls = vec![V::Null; r.fields.len()];
    let mut join_bytes = 0usize;
    let mut emit = |lhs: &Row, rhs: &Row, test: bool| -> R<bool> {
        let row: Row = lhs.iter().chain(rhs).cloned().collect();
        if test && !passes(Some(on), &row, None)? {
            return Ok(false);
        }
        push_join(&mut out, &mut join_bytes, row)?;
        Ok(true)
    };
    if active {
        if let Some((x, y)) = keys.filter(|_| merge) {
            // Input ordering comes from both tables' physical PK indexes.
            // Keys on both sides are unique, so there is no duplicate run.
            let mut j = 0;
            for lhs in &l.rows {
                while j < r.rows.len() && cmp(&r.rows[j][y], &lhs[x])?.is_lt() {
                    j += 1
                }
                if j < r.rows.len() && cmp(&r.rows[j][y], &lhs[x])?.is_eq() {
                    emit(lhs, &r.rows[j], false)?;
                } else if left {
                    emit(lhs, &nulls, false)?;
                }
            }
        } else if let Some((x, y)) = keys.filter(|_| use_hash) {
            let (build, probe, idx, probe_idx) = if swap {
                (&l.rows, &r.rows, x, y)
            } else {
                (&r.rows, &l.rows, y, x)
            };
            let mut map = HashMap::<String, Vec<&Row>>::new();
            if let (Some(b), Some(p)) = (
                build.iter().find(|r| !r[idx].is_null()),
                probe.iter().find(|r| !r[probe_idx].is_null()),
            ) {
                cmp(&b[idx], &p[probe_idx])?;
            }
            for row in build {
                if !row[idx].is_null() {
                    map.entry(join_key(&row[idx])).or_default().push(row)
                }
            }
            for row in probe {
                if let Some(matches) = map.get(&join_key(&row[probe_idx])) {
                    for m in matches {
                        if swap {
                            emit(m, row, false)?;
                        } else {
                            emit(row, m, false)?;
                        }
                    }
                } else if left {
                    emit(row, &nulls, false)?;
                }
            }
        } else {
            if l.rows.len().saturating_mul(r.rows.len()) > 10_000_000 {
                return Err("nested loop comparison budget exceeded".into());
            }
            for lhs in &l.rows {
                let mut matched = false;
                for rhs in &r.rows {
                    matched |= emit(lhs, rhs, true)?
                }
                if !matched && left {
                    emit(lhs, &nulls, false)?;
                }
            }
        }
    }
    plan.end(active, out.len(), start);
    l.fields.extend(r.fields);
    Ok(Relation {
        fields: l.fields,
        rows: out,
        plan,
        sorted: None,
    })
}
