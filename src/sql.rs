//! TITAN SQL — deterministic snapshot-local statements. Transaction boundaries
//! are implemented by the surrounding MVCC/replication layer. SQL never opens
//! a network connection or loads an extension.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as V};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::{cmp::Ordering, sync::Arc, time::Instant};

mod decimal;
mod typed;
mod uuid;
mod eval;
#[cfg(feature = "convergence-typed-sql-lab")]
mod fk_lab;
#[cfg(feature = "convergence-uuid-composite-fk-lab")]
mod fk_composite;
mod parse;
pub mod permissions;
mod point;
pub(crate) use point::PointWrite;
mod query;
pub use query::IndexedView;
mod sort;
use eval::*;
use parse::*;
use query::*;
pub(crate) use query::ReadPlans;

type R<T> = Result<T, String>;
type Row = Vec<V>;
type Fields = Vec<(String, String)>;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Database {
    // MVCC snapshots share inactive tables and rows.
    tables: BTreeMap<String, Arc<Table>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Table {
    cols: Vec<Column>,
    rows: BTreeMap<String, Arc<Row>>,
    // Each non-primary UNIQUE maps an encoded scalar to its primary key.
    unique: BTreeMap<usize, BTreeMap<String, String>>,
    serial: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Column {
    name: String,
    kind: Kind,
    primary: bool,
    unique: bool,
    nullable: bool,
    reference: Option<Reference>,
    default: V,
}

// NO ACTION keeps the legacy JSON pair ["parent","key"]. A cascade uses
// a distinct object so an earlier reader cannot silently drop the action.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Reference {
    NoAction(String, String),
    #[cfg(feature = "convergence-typed-sql-lab")]
    Cascade { cascade: (String, String) },
    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
    PairKey { uuid_pair_key: String },
    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
    PairNoAction { uuid_pair_no_action: fk_composite::Target },
    #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
    PairCascade { uuid_pair_cascade: fk_composite::Target },
}
impl Reference {
    fn target(&self) -> Option<(&str, &str)> {
        match self {
            Self::NoAction(parent, column) => Some((parent, column)),
            #[cfg(feature = "convergence-typed-sql-lab")]
            Self::Cascade { cascade: (parent, column) } => Some((parent, column)),
            #[cfg(feature = "convergence-uuid-composite-fk-lab")]
            Self::PairKey { .. } | Self::PairNoAction { .. } => None,
            #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
            Self::PairCascade { .. } => None,
        }
    }

    #[cfg(feature = "convergence-typed-sql-lab")]
    fn parent(&self) -> Option<&str> {
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        if let Some(target) = self.uuid_pair() {
            return Some(&target.parent);
        }
        self.target().map(|(parent, _)| parent)
    }

    #[cfg(feature = "convergence-typed-sql-lab")]
    fn cascades(&self) -> bool {
        #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
        if matches!(self, Self::PairCascade { .. }) { return true; }
        matches!(self, Self::Cascade { .. })
    }

    #[cfg(feature = "convergence-uuid-composite-fk-lab")]
    fn uuid_pair(&self) -> Option<&fk_composite::Target> {
        match self {
            Self::PairNoAction { uuid_pair_no_action } => Some(uuid_pair_no_action),
            #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
            Self::PairCascade { uuid_pair_cascade } => Some(uuid_pair_cascade),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
enum Kind {
    Integer,
    Real,
    Text,
    Boolean,
    #[cfg_attr(not(feature = "convergence-typed-sql-lab"), serde(skip))]
    Numeric38x12,
    #[cfg_attr(not(feature = "convergence-typed-sql-lab"), serde(skip))]
    Uuid,
}

impl Column {
    fn clean(&self, v: V) -> R<V> {
        if v.is_null() {
            return if self.nullable {
                Ok(v)
            } else {
                Err(format!("{} may not be NULL", self.name))
            };
        }
        match self.kind {
            Kind::Integer if v.is_i64() => Ok(v),
            Kind::Real if v.is_number() => real(number(&v)?),
            Kind::Text if v.is_string() => Ok(v),
            Kind::Boolean if v.is_boolean() => Ok(v),
            Kind::Numeric38x12 if decimal::get(&v).is_some() => Ok(v),
            Kind::Uuid => uuid::clean(v),
            _ => Err(format!("expected {:?} for {}", self.kind, self.name)),
        }
    }
}

impl Table {
    fn column(&self, name: &str) -> R<usize> {
        self.cols
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| format!("unknown column {name}"))
    }
    fn pk(&self) -> Option<usize> {
        self.cols.iter().position(|c| c.primary)
    }
    fn fields(&self, alias: &str) -> Fields {
        self.cols
            .iter()
            .map(|c| (alias.to_owned(), c.name.clone()))
            .collect()
    }
    fn make(db: &Database, name: &str, mut cols: Vec<Column>) -> R<Self> {
        if cols.is_empty() || cols.len() > 256 {
            return Err("need 1..256 columns".into());
        }
        let mut pk = false;
        let mut names = BTreeSet::new();
        let mut unique = BTreeMap::new();
        for (i, c) in cols.iter_mut().enumerate() {
            if c.kind == Kind::Numeric38x12 {
                if c.primary || c.unique || c.reference.is_some() {
                    return Err("exact decimal lab columns cannot be keys or references".into());
                }
                if !c.default.is_null() {
                    return Err("exact decimal lab columns cannot have explicit defaults".into());
                }
            }
            if !names.insert(c.name.clone()) {
                return Err(format!("duplicate column {}", c.name));
            }
            if c.primary {
                if pk {
                    return Err("multiple primary keys".into());
                }
                pk = true;
                c.unique = true;
                c.nullable = false
            } else if c.unique {
                unique.insert(i, BTreeMap::new());
            }
            if !c.default.is_null() {
                c.default = c.clean(c.default.clone())?;
            }
            if let Some((parent, col)) = c.reference.as_ref().and_then(Reference::target) {
                #[cfg(feature = "convergence-typed-sql-lab")]
                if c.reference.as_ref().is_some_and(Reference::cascades)
                    && !matches!(c.kind, Kind::Integer | Kind::Uuid) {
                    return Err("FK lab ON DELETE CASCADE requires exactly matching BIGINT-family or UUID keys".into());
                }
                if parent == name {
                    return Err("self references not supported".into());
                }
                let p = db.table(parent)?;
                let target = &p.cols[p.column(col)?];
                if !target.primary || target.kind != c.kind {
                    return Err("references require a matching primary key type".into());
                }
            }
        }
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        fk_composite::check_definition(db, name, &cols)?;
        Ok(Self {
            cols,
            unique,
            ..Self::default()
        })
    }
}

impl Database {
    fn table(&self, t: &str) -> R<&Table> {
        self.tables
            .get(t)
            .map(Arc::as_ref)
            .ok_or_else(|| format!("unknown table {t}"))
    }
    /// Verify every primary entry, secondary mapping and foreign key without
    /// trusting stored index contents. Intended for recovery or explicit audit,
    /// not the hot read path. Works on an immutable snapshot.
    pub fn check(&self) -> R<()> {
        #[cfg(feature = "convergence-typed-sql-lab")]
        fk_lab::check_catalog(self, None)?;
        for (name, t) in &self.tables {
            let schema = Table::make(self, name, t.cols.clone())?;
            if schema.cols != t.cols || !schema.unique.keys().eq(t.unique.keys()) {
                return Err(format!("invalid schema or unique index list in {name}"));
            }
            let primary = t.pk();
            let mut indexed = BTreeMap::new();
            for (key, row) in &t.rows {
                if row.len() != t.cols.len() {
                    return Err(format!("row width mismatch in {name}"));
                }
                if let Some(i) = primary {
                    if &encode(&row[i]) != key {
                        return Err(format!("primary key mismatch in {name}"));
                    }
                } else {
                    let ordinal = u64::from_str_radix(key, 16)
                        .map_err(|_| format!("bad row id in {name}"))?;
                    if ordinal == 0 || ordinal > t.serial || format!("{ordinal:016x}") != *key {
                        return Err(format!("invalid row sequence in {name}"));
                    }
                }
                for (i, (column, v)) in t.cols.iter().zip(row.iter()).enumerate() {
                    if column.clean(v.clone())? != *v {
                        return Err(format!("type mismatch in {name}"));
                    }
                    if v.is_null() {
                        continue;
                    }
                    if let Some((parent, _)) = column.reference.as_ref().and_then(Reference::target) {
                        if !self.table(parent)?.rows.contains_key(&encode(v)) {
                            return Err(format!("invalid foreign key in {name}"));
                        }
                    }
                    if let Some(index) = t.unique.get(&i) {
                        if index.get(&encode(v)) != Some(key) {
                            return Err(format!("invalid unique index mapping in {name}"));
                        }
                        *indexed.entry(i).or_insert(0usize) += 1;
                    }
                }
            }
            for (i, index) in &t.unique {
                if index.len() != indexed.get(i).copied().unwrap_or_default() {
                    return Err(format!("orphaned unique entries in {name}"));
                }
            }
        }
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        fk_composite::check(self)?;
        Ok(())
    }

    pub fn catalog(&self) -> V {
        V::Array(
            self.tables
                .iter()
                .map(|(name, t)| {
                    json!({
                        "name":name,"columns":t.cols,"rows":t.rows.len()
                    })
                })
                .collect(),
        )
    }

    /// Reject ALTER/DROP or removal of keys referenced by existing rows.
    fn referenced(&self, name: &str, changed: Option<&BTreeSet<String>>) -> R<()> {
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        if changed.is_none() {
            fk_composite::reject_drop(self, name)?;
        }
        if matches!(changed,Some(keys) if keys.is_empty()) {
            return Ok(());
        }
        for (child, t) in &self.tables {
            for (i, c) in t.cols.iter().enumerate() {
                if matches!(c.reference.as_ref().and_then(Reference::target),Some((p,_)) if p==name) {
                    if let Some(keys) = changed {
                        if !t
                            .rows
                            .values()
                            .any(|r| !r[i].is_null() && keys.contains(&encode(&r[i])))
                        {
                            continue;
                        }
                    }
                    return Err(format!(
                        "foreign key from {child}.{} references {name}",
                        c.name
                    ));
                }
            }
        }
        Ok(())
    }

    fn alter(&mut self, name: &str, add: Option<Column>, drop: Option<&str>) -> R<()> {
        let old = self.table(name)?;
        let mut cols = old.cols.clone();
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for row in old.rows.values() {
            charge_edit(&mut bytes, row)?;
            if let Some(c) = &add {
                charge_edit(&mut bytes, std::slice::from_ref(&c.default))?
            }
            rows.push((**row).clone())
        }
        if let Some(c) = add {
            for r in &mut rows {
                r.push(c.default.clone())
            }
            cols.push(c)
        }
        if let Some(col) = drop {
            let i = old.column(col)?;
            if cols[i].primary {
                self.referenced(name, None)?
            }
            cols.remove(i);
            for r in &mut rows {
                r.remove(i);
            }
        }
        let definition = Table::make(self, name, cols)?;
        #[cfg(feature = "convergence-typed-sql-lab")]
        fk_lab::check_catalog(self, Some((name, &definition.cols)))?;
        let mut table = Self::prepare(self, definition, rows)?;
        table.serial = table.serial.max(old.serial);
        self.tables.insert(name.to_owned(), Arc::new(table));
        Ok(())
    }

    fn prepare(&self, mut table: Table, rows: Vec<Row>) -> R<Table> {
        let edits = self.stage(&table, &BTreeSet::new(), rows)?;
        edits.apply(&mut table, &BTreeSet::new());
        Ok(table)
    }

    /// Validate the complete replacement delta before mutating any indexes.
    /// This also permits set-wise swaps of two UNIQUE values in one UPDATE.
    fn stage(&self, t: &Table, removed: &BTreeSet<String>, rows: Vec<Row>) -> R<Changes> {
        let mut delta = Changes {
            serial: t.serial,
            ..Changes::default()
        };
        let primary = t.pk();
        for mut row in rows {
            if row.len() != t.cols.len() {
                return Err("row width mismatch".into());
            }
            for (val, col) in row.iter_mut().zip(&t.cols) {
                *val = col.clean(val.take())?;
                if !val.is_null() {
                    if let Some((p, _)) = col.reference.as_ref().and_then(Reference::target) {
                        if !self.table(p)?.rows.contains_key(&encode(val)) {
                            return Err(format!("foreign key violation on {}", col.name));
                        }
                    }
                }
            }
            let key = if let Some(i) = primary {
                encode(&row[i])
            } else {
                delta.serial = delta.serial.checked_add(1).ok_or("row id exhausted")?;
                format!("{:016x}", delta.serial)
            };
            if (t.rows.contains_key(&key) && !removed.contains(&key))
                || delta.rows.contains_key(&key)
            {
                return Err("duplicate primary key".into());
            }
            for (i, index) in &t.unique {
                let v = &row[*i];
                if v.is_null() {
                    continue;
                }
                let uk = encode(v);
                if index.get(&uk).is_some_and(|k| !removed.contains(k))
                    || delta
                        .unique
                        .entry(*i)
                        .or_default()
                        .insert(uk, key.clone())
                        .is_some()
                {
                    return Err(format!("unique violation on {}", t.cols[*i].name));
                }
            }
            delta.rows.insert(key, Arc::new(row));
        }
        Ok(delta)
    }
    fn prepare_change(&self, name: &str, remove: &BTreeSet<String>, add: Vec<Row>) -> R<Changes> {
        let table = self.table(name)?;
        let edits = self.stage(table, remove, add)?;
        if !remove.is_empty() {
            let gone = remove
                .iter()
                .filter(|k| !edits.rows.contains_key(*k))
                .cloned()
                .collect();
            self.referenced(name, Some(&gone))?;
        }
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        fk_composite::preflight(self, name, remove, &edits, None)?;
        Ok(edits)
    }
}

#[derive(Default)]
struct Changes {
    rows: BTreeMap<String, Arc<Row>>,
    unique: BTreeMap<usize, BTreeMap<String, String>>,
    serial: u64,
}
impl Changes {
    fn apply(self, t: &mut Table, remove: &BTreeSet<String>) {
        for key in remove {
            if let Some(row) = t.rows.remove(key) {
                for (i, index) in &mut t.unique {
                    index.remove(&encode(&row[*i]));
                }
            }
        }
        for (i, values) in self.unique {
            t.unique.entry(i).or_default().extend(values)
        }
        t.rows.extend(self.rows);
        t.serial = self.serial;
    }
}

pub fn is_read(sql: &str) -> bool {
    matches!(parse::parse(sql), Ok(Stmt::Read(..)))
}

fn charge_edit(bytes: &mut usize, row: &[V]) -> R<()> {
    *bytes = bytes.saturating_add(sort::size(row));
    if *bytes > 128 * 1024 * 1024 {
        return Err("write delta exceeds 128 MiB".into());
    }
    Ok(())
}

fn indices(t: &Table, fields: &[String]) -> R<Vec<usize>> {
    let mut seen = BTreeSet::new();
    let mut indices = Vec::new();
    for field in fields {
        let i = t.column(field)?;
        if !seen.insert(i) {
            return Err("duplicate assignment".into());
        }
        indices.push(i)
    }
    Ok(indices)
}

fn validate_params(params: &[V]) -> R<()> {
    if params
        .iter()
        .any(|v| v.is_array() || v.is_object() || (v.is_u64() && !v.is_i64()))
    {
        return Err("parameters must be scalar values; integers are signed 64-bit".into());
    }
    Ok(())
}

struct Dml {
    label: &'static str,
    name: String,
    affected: usize,
    remove: BTreeSet<String>,
    edits: Changes,
    #[cfg(feature = "convergence-typed-sql-lab")]
    cascade: fk_lab::DeletePlan,
}

// Both publication modes use the same binding, predicate evaluation,
// assignment semantics and complete constraint validation. A point plan
// declines unsupported statements before enumerating a range or table.
fn prepare_dml(db: &Database, mut stmt: Stmt, params: &[V], point_only: bool) -> R<Option<Dml>> {
    if cfg!(feature = "convergence-typed-sql-lab") {
        typed::dml_guard(&mut stmt, db, params)?;
    }
    #[cfg(feature = "convergence-typed-sql-lab")]
    let cascade_root =
        matches!(&stmt, Stmt::Delete(name, _) if fk_lab::has_cascade(db, name));
    #[cfg(feature = "convergence-typed-sql-lab")]
    let mut cascade_inspections = 0;
    let (label, name, affected, remove, add) = match stmt {
        Stmt::Insert(name, fields, rows) => {
            let t = db.table(&name)?;
            let pos = if fields.is_empty() {
                (0..t.cols.len()).collect()
            } else {
                indices(t, &fields)?
            };
            let mut add = Vec::with_capacity(rows.len());
            let mut bytes = 0usize;
            for expressions in rows {
                if expressions.len() != pos.len() {
                    return Err("INSERT arity mismatch".into());
                }
                let mut row: Row = t.cols.iter().map(|c| c.default.clone()).collect();
                for (mut e, i) in expressions.into_iter().zip(&pos) {
                    bind(&mut e, &[], params, false)?;
                    row[*i] = eval(&e, &[], None)?
                }
                charge_edit(&mut bytes, &row)?;
                add.push(row)
            }
            let n = add.len();
            ("Insert", name, n, BTreeSet::new(), add)
        }
        Stmt::Update(..) | Stmt::Delete(..) => {
            let (name, mut assignments, mut pred, delete) = match stmt {
                Stmt::Update(n, a, f) => (n, a, f, false),
                Stmt::Delete(n, f) => (n, Vec::new(), f, true),
                _ => unreachable!(),
            };
            let t = db.table(&name)?;
            let cols = t.fields(&name);
            if let Some(p) = &mut pred {
                bind(p, &cols, params, false)?
            }
            let keys = assignments.iter().map(|a| a.0.clone()).collect::<Vec<_>>();
            let pos = indices(t, &keys)?;
            for (_, e) in &mut assignments {
                bind(e, &cols, params, false)?
            }
            let mut remove = BTreeSet::new();
            let mut add = Vec::new();
            let mut bytes = 0usize;
            let access = Access::choose(t, pred.as_ref());
            if point_only
                && (!matches!(access, Access::Primary(_))
                    || t.pk().is_some_and(|pk| pos.contains(&pk)))
            {
                return Ok(None);
            }
            for (key, row) in access.open(t) {
                #[cfg(feature = "convergence-typed-sql-lab")]
                if cascade_root {
                    fk_lab::charge_scan(&mut cascade_inspections)?;
                }
                if !passes(pred.as_ref(), row, None)? {
                    continue;
                }
                #[cfg(feature = "convergence-typed-sql-lab")]
                if cascade_root {
                    if remove.len() >= fk_lab::CASCADE_ROW_LIMIT {
                        return Err("FK cascade exceeds the row budget".into());
                    }
                }
                remove.insert(key.clone());
                if !delete {
                    let mut new = (**row).clone();
                    for ((_, e), i) in assignments.iter().zip(&pos) {
                        new[*i] = eval(e, row, None)?
                    }
                    charge_edit(&mut bytes, &new)?;
                    add.push(new)
                }
            }
            let n = remove.len();
            (
                if delete { "Delete" } else { "Update" },
                name,
                n,
                remove,
                add,
            )
        }
        _ => return Ok(None),
    };
    #[cfg(not(feature = "convergence-typed-sql-lab"))]
    let edits = db.prepare_change(&name, &remove, add)?;
    #[cfg(feature = "convergence-typed-sql-lab")]
    let (edits, cascade) = if cascade_root {
        if point_only {
            return Ok(None);
        }
        let plan = fk_lab::plan_delete(db, &name, &remove, cascade_inspections)?;
        let edits = db.stage(db.table(&name)?, &remove, add)?;
        #[cfg(feature = "convergence-uuid-composite-fk-lab")]
        fk_composite::preflight(db, &name, &remove, &edits, Some(&plan))?;
        (edits, plan)
    } else {
        (db.prepare_change(&name, &remove, add)?, Default::default())
    };
    Ok(Some(Dml {
        label,
        name,
        affected,
        remove,
        edits,
        #[cfg(feature = "convergence-typed-sql-lab")]
        cascade,
    }))
}

fn write_result(label: &str, name: &str, affected: usize, start: Instant) -> R<V> {
    Ok(json!({"columns":[],"rows":[],"affected":affected,"plan":[{
        "id":0,"parent":null,"operator":label,"detail":name,"estimated_rows":null,
        "estimated_cost":null,"actual_rows":affected,"elapsed_us":start.elapsed().as_micros() as u64
    }]}))
}

pub fn run(db: &mut Database, sql: &str, params: &[V]) -> R<V> {
    let start = Instant::now();
    validate_params(params)?;
    let stmt = parse::parse(sql)?;
    let (label, name, affected) = match stmt {
        Stmt::Read(q, mode) => return query::read(db, *q, params, mode),
        Stmt::Create(name, cols, conditional) => {
            if db.tables.contains_key(&name) {
                if !conditional {
                    return Err(format!("table {name} exists"));
                }
            } else {
                let t = Table::make(db, &name, cols)?;
                #[cfg(feature = "convergence-typed-sql-lab")]
                fk_lab::check_catalog(db, Some((&name, &t.cols)))?;
                db.tables.insert(name.clone(), Arc::new(t));
            }
            ("Create Table", name, 0)
        }
        Stmt::Drop(name, conditional) => {
            db.referenced(&name, None)?;
            if db.tables.remove(&name).is_none() && !conditional {
                return Err(format!("unknown table {name}"));
            }
            ("Drop Table", name, 0)
        }
        Stmt::Add(name, col) => {
            if cfg!(feature = "convergence-typed-sql-lab")
                && (matches!(col.kind, Kind::Uuid | Kind::Numeric38x12) || typed::present(db.table(&name)?)) {
                return Err("ALTER is not supported on a combined typed lab table".into());
            }
            db.alter(&name, Some(col), None)?;
            ("Add Column", name, 0)
        }
        Stmt::Remove(name, col) => {
            if cfg!(feature = "convergence-typed-sql-lab") && typed::present(db.table(&name)?) {
                return Err("ALTER is not supported on a combined typed lab table".into());
            }
            db.alter(&name, None, Some(&col))?;
            ("Drop Column", name, 0)
        }
        Stmt::Insert(..) | Stmt::Update(..) | Stmt::Delete(..) => {
            let dml = prepare_dml(db, stmt, params, false)?.ok_or("invalid DML")?;
            let table = db.tables.get_mut(&dml.name).ok_or("unknown table")?;
            dml.edits.apply(Arc::make_mut(table), &dml.remove);
            #[cfg(feature = "convergence-typed-sql-lab")]
            fk_lab::apply_children(db, dml.cascade);
            (dml.label, dml.name, dml.affected)
        }
    };
    write_result(label, &name, affected, start)
}
