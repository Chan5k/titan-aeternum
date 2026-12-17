//! Offline fixed decimal SQL binding. A typed expression never enters the
//! default f64 evaluator, and an untyped value never acquires this type.
use super::*;

#[path = "decimal38x12_core.rs"]
mod core;
use self::core::Decimal38x12 as Decimal;

const TAG: &str = "$numeric_38_12";
pub(super) const CONSTRUCTOR: &str = "convergence_decimal";

fn cell(value: Decimal) -> V {
    json!({ TAG: value.scaled().to_string() })
}

pub(super) fn get(v: &V) -> Option<Decimal> {
    let m = v.as_object()?;
    if m.len() != 1 {
        return None;
    }
    let raw = m.get(TAG)?.as_str()?;
    if raw.is_empty() || raw.len() > 39 {
        return None;
    }
    let n: i128 = raw.parse().ok()?;
    // One encoded value per integer, including zero.
    if n.to_string() != raw {
        return None;
    }
    Decimal::from_scaled(n).ok()
}

pub(super) fn wire(v: &mut V) {
    if let Some(value) = get(v) {
        *v = V::String(value.to_string());
    }
}

pub(super) fn arithmetic(op: &str, a: &V, b: &V) -> R<V> {
    let a = get(a).ok_or("NUMERIC(38,12) operation requires exact operands")?;
    let b = get(b).ok_or("NUMERIC(38,12) operation requires exact operands")?;
    match op {
        "+" => a.checked_add(b),
        "-" => a.checked_sub(b),
        _ => return Err("unsupported exact decimal operation".into()),
    }
    .map(cell)
    .map_err(|e| e.to_string())
}

pub(super) fn present(t: &Table) -> bool {
    cfg!(feature = "convergence-decimal-lab")
        && t.cols.iter().any(|c| c.kind == Kind::Numeric38x12)
}

fn mentions(e: &Expr, db: &Database) -> bool {
    match e {
        Expr::Sub(q) => uses(q, db),
        Expr::In(x, q) => mentions(x, db) || uses(q, db),
        Expr::Op(op, args) => op == CONSTRUCTOR || args.iter().any(|a| mentions(a, db)),
        Expr::Set(a, _) | Expr::Agg(_, a) => mentions(a, db),
        _ => false,
    }
}

pub(super) fn uses(q: &Query, db: &Database) -> bool {
    q.from.iter().any(|f| {
        let base = match &f.source {
            Source::Table(name) => db.tables.get(name).is_some_and(|t| present(t)),
            Source::Derived(sub) => uses(sub, db),
        };
        base || f.on.as_ref().is_some_and(|e| mentions(e, db))
    }) || q.ctes.iter().any(|(_, sub)| uses(sub, db))
        || q.fields.iter().map(|(e, _)| e).chain(&q.filter).chain(&q.group)
            .chain(&q.having).chain(q.order.iter().map(|(e, _)| e))
            .chain(&q.limit).chain(&q.offset).any(|e| mentions(e, db))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ty {
    Exact,
    Plain,
    Null,
}

fn exact_pair(a: Ty, b: Ty) -> bool {
    matches!((a, b), (Ty::Exact, Ty::Exact | Ty::Null) | (Ty::Null, Ty::Exact))
}

fn scalar(e: &mut Expr, t: &Table, alias: &str, params: &[V], columns: bool) -> R<Ty> {
    match e {
        Expr::Col(a, name) if columns && a.as_deref().is_none_or(|a| a == alias) => {
            Ok(if t.cols[t.column(name)?].kind == Kind::Numeric38x12 { Ty::Exact } else { Ty::Plain })
        }
        Expr::Lit(v) if v.is_null() => Ok(Ty::Null),
        Expr::Lit(_) => Ok(Ty::Plain),
        Expr::Param(i) => {
            // Validate even on empty tables before optimization opens an index.
            params.get(*i).ok_or("missing parameter")?;
            Ok(Ty::Plain)
        }
        Expr::Op(op, args) if op == CONSTRUCTOR => {
            let input = match args.as_slice() {
                [Expr::Lit(v)] => v,
                [Expr::Param(i)] => params.get(*i).ok_or("missing DECIMAL parameter")?,
                _ => return Err("DECIMAL requires explicit text literal or text parameter".into()),
            };
            let text = input.as_str().ok_or("DECIMAL requires text; numbers are not coerced")?;
            let value: Decimal = text.parse::<Decimal>().map_err(|e| e.to_string())?;
            *e = Expr::Lit(cell(value));
            Ok(Ty::Exact)
        }
        Expr::Op(op, args) if matches!(op.as_str(), "+" | "-") => {
            let [a, b] = args.as_mut_slice() else {
                return Err("exact decimal arithmetic requires two operands".into());
            };
            let a = scalar(a, t, alias, params, columns)?;
            let b = scalar(b, t, alias, params, columns)?;
            if !exact_pair(a, b) {
                return Err("exact decimal arithmetic requires exact operands or SQL NULL".into());
            }
            Ok(Ty::Exact)
        }
        _ => Err("unsupported expression in the exact decimal SQL lab".into()),
    }
}

fn predicate(e: &mut Expr, t: &Table, alias: &str, params: &[V]) -> R<()> {
    let Expr::Op(op, args) = e else {
        return Err("unsupported predicate in the exact decimal SQL lab".into());
    };
    match (op.as_str(), args.as_mut_slice()) {
        ("and" | "or", [a, b]) => {
            predicate(a, t, alias, params)?;
            predicate(b, t, alias, params)
        }
        ("not", [a]) => predicate(a, t, alias, params),
        ("isnull" | "notnull", [a]) => scalar(a, t, alias, params, true).map(|_| ()),
        ("=" | "!=" | "<>" | "<" | ">" | "<=" | ">=", [a, b]) => {
            let a = scalar(a, t, alias, params, true)?;
            let b = scalar(b, t, alias, params, true)?;
            if (a == Ty::Exact || b == Ty::Exact) && !exact_pair(a, b) {
                return Err("exact decimal and other SQL types cannot be implicitly compared".into());
            }
            Ok(())
        }
        _ => Err("unsupported predicate in the exact decimal SQL lab".into()),
    }
}

/// Validate/replace exact constructors before the ordinary SQL binder opens
/// any table or cache plan. Unsupported query shapes fail on empty tables too.
pub(super) fn read_guard(q: &mut Query, db: &Database, params: &[V]) -> R<bool> {
    if !uses(q, db) {
        return Ok(false);
    }
    let [from] = q.from.as_slice() else {
        return Err("exact decimal SQL requires one lab base table".into());
    };
    let Source::Table(name) = &from.source else {
        return Err("exact decimal has no derived-table support".into());
    };
    let t = db.table(name)?;
    if !present(t) || !q.ctes.is_empty() || from.on.is_some() || from.left
        || !q.group.is_empty() || q.having.is_some() || q.distinct
        || q.limit.as_ref().is_some_and(|e| !matches!(e, Expr::Param(_) | Expr::Lit(_)))
        || q.offset.as_ref().is_some_and(|e| !matches!(e, Expr::Param(_) | Expr::Lit(_)))
    {
        return Err("unsupported query shape in the exact decimal SQL lab".into());
    }
    for (e, _) in &mut q.fields {
        match e {
            Expr::Star(a) if a.as_deref().is_none_or(|a| a == from.alias) => (),
            Expr::Agg(f, arg) if f == "count" && matches!(arg.as_ref(), Expr::Star(None)) => (),
            _ => { scalar(e, t, &from.alias, params, true)?; }
        }
    }
    for (e, _) in &mut q.order {
        if !matches!(e, Expr::Col(..)) {
            return Err("exact decimal lab ORDER BY requires a source column".into());
        }
        scalar(e, t, &from.alias, params, true)?;
    }
    if let Some(e) = &mut q.filter {
        predicate(e, t, &from.alias, params)?;
    }
    Ok(true)
}

fn assignment(e: &mut Expr, kind: Kind, t: &Table, table: &str, p: &[V], columns: bool) -> R<()> {
    let actual = scalar(e, t, table, p, columns)?;
    if actual == Ty::Null || (kind == Kind::Numeric38x12) == (actual == Ty::Exact) {
        Ok(())
    } else {
        Err("NUMERIC(38,12) assignment requires a declared exact decimal source or DECIMAL(text)".into())
    }
}

pub(super) fn dml_guard(stmt: &mut Stmt, db: &Database, params: &[V]) -> R<()> {
    let name = match stmt {
        Stmt::Insert(n, _, _) | Stmt::Update(n, _, _) | Stmt::Delete(n, _) => n.clone(),
        _ => return Ok(()),
    };
    let t = db.table(&name)?;
    if !present(t) {
        let used = match stmt {
            Stmt::Insert(_, _, rows) => rows.iter().flatten().any(|e| mentions(e, db)),
            Stmt::Update(_, set, pred) => set.iter().any(|(_, e)| mentions(e, db))
                || pred.as_ref().is_some_and(|e| mentions(e, db)),
            Stmt::Delete(_, pred) => pred.as_ref().is_some_and(|e| mentions(e, db)),
            _ => unreachable!(),
        };
        return if used { Err("DECIMAL(text) is only available on a declared exact lab table".into()) } else { Ok(()) };
    }
    match stmt {
        Stmt::Insert(_, fields, rows) => {
            let pos = if fields.is_empty() { (0..t.cols.len()).collect() } else { indices(t, fields)? };
            for row in rows {
                if row.len() != pos.len() { return Err("INSERT arity mismatch".into()); }
                for (e, &i) in row.iter_mut().zip(&pos) {
                    assignment(e, t.cols[i].kind, t, &name, params, false)?;
                }
            }
        }
        Stmt::Update(_, set, pred) => {
            for (field, e) in set {
                assignment(e, t.cols[t.column(field)?].kind, t, &name, params, true)?;
            }
            if let Some(e) = pred { predicate(e, t, &name, params)?; }
        }
        Stmt::Delete(_, pred) => {
            if let Some(e) = pred { predicate(e, t, &name, params)?; }
        }
        _ => unreachable!(),
    }
    Ok(())
}
