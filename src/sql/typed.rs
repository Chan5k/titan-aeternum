//! Offline typed SQL binder. Declared operand kind drives coercion; a row's
//! JSON representation can never promote an ordinary scalar to another type.
use super::*;

pub(super) fn present(t: &Table) -> bool {
    cfg!(feature = "convergence-typed-sql-lab")
        && t.cols.iter().any(|c| matches!(c.kind, Kind::Uuid | Kind::Numeric38x12))
}

fn mentions(e: &Expr, db: &Database) -> bool {
    match e {
        Expr::Sub(q) => uses(q, db),
        Expr::In(x, q) => mentions(x, db) || uses(q, db),
        Expr::Op(op, args) => op == decimal::CONSTRUCTOR || args.iter().any(|a| mentions(a, db)),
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
    Uuid,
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
            Ok(match t.cols[t.column(name)?].kind {
                Kind::Uuid => Ty::Uuid,
                Kind::Numeric38x12 => Ty::Exact,
                _ => Ty::Plain,
            })
        }
        Expr::Lit(v) if v.is_null() => Ok(Ty::Null),
        Expr::Lit(_) => Ok(Ty::Plain),
        Expr::Param(i) => {
            // Validate even on empty tables before optimization opens an index.
            params.get(*i).ok_or("missing parameter")?;
            Ok(Ty::Plain)
        }
        Expr::Op(op, args) if op == decimal::CONSTRUCTOR => {
            let input = match args.as_slice() {
                [Expr::Lit(v)] => v,
                [Expr::Param(i)] => params.get(*i).ok_or("missing DECIMAL parameter")?,
                _ => return Err("DECIMAL requires explicit text literal or text parameter".into()),
            };
            *e = Expr::Lit(decimal::input(input)?);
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
        _ => Err("unsupported expression in the combined typed SQL lab".into()),
    }
}

/// In the UUID context only, classify direct SQL text or NULL. An ordinary
/// TEXT column is not an implicit way to acquire the UUID type.
fn bind_uuid(e: &mut Expr, params: &[V]) -> R<()> {
    let v = match e {
        Expr::Lit(v) => v.clone(),
        Expr::Param(i) => params.get(*i).ok_or("missing UUID parameter")?.clone(),
        _ => return Err("UUID operand needs a UUID column or a UUID literal/parameter".into()),
    };
    *e = Expr::Lit(if v.is_null() { V::Null } else { uuid::clean(v)? });
    Ok(())
}

fn predicate(e: &mut Expr, t: &Table, alias: &str, params: &[V]) -> R<()> {
    let Expr::Op(op, args) = e else {
        return Err("unsupported predicate in the combined typed SQL lab".into());
    };
    match (op.as_str(), args.as_mut_slice()) {
        ("and" | "or", [a, b]) => {
            predicate(a, t, alias, params)?;
            predicate(b, t, alias, params)
        }
        ("not", [a]) => predicate(a, t, alias, params),
        ("isnull" | "notnull", [a]) => scalar(a, t, alias, params, true).map(|_| ()),
        ("=" | "!=" | "<>" | "<" | ">" | "<=" | ">=", [a, b]) => {
            let left = scalar(a, t, alias, params, true)?;
            let right = scalar(b, t, alias, params, true)?;
            if left == Ty::Exact || right == Ty::Exact {
                return if exact_pair(left, right) { Ok(()) }
                    else { Err("exact decimal and other SQL types cannot be implicitly compared".into()) };
            }
            match (left, right) {
                (Ty::Uuid, Ty::Plain) => bind_uuid(b, params),
                (Ty::Plain, Ty::Uuid) => bind_uuid(a, params),
                _ => Ok(()),
            }
        }
        _ => Err("unsupported predicate in the combined typed SQL lab".into()),
    }
}

/// Validate/replace exact constructors before the ordinary SQL binder opens
/// any table or cache plan. Unsupported query shapes fail on empty tables too.
pub(super) fn read_guard(q: &mut Query, db: &Database, params: &[V]) -> R<bool> {
    if !uses(q, db) {
        return Ok(false);
    }
    let [from] = q.from.as_slice() else {
        return Err("typed SQL lab requires one typed base table".into());
    };
    let Source::Table(name) = &from.source else {
        return Err("typed SQL lab has no derived-table support".into());
    };
    let t = db.table(name)?;
    if !present(t) || !q.ctes.is_empty() || from.on.is_some() || from.left
        || !q.group.is_empty() || q.having.is_some() || q.distinct
        || q.limit.as_ref().is_some_and(|e| !matches!(e, Expr::Param(_) | Expr::Lit(_)))
        || q.offset.as_ref().is_some_and(|e| !matches!(e, Expr::Param(_) | Expr::Lit(_)))
    {
        return Err("unsupported query shape in the combined typed SQL lab".into());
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
            return Err("typed SQL lab ORDER BY requires a source column".into());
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
    match (kind, actual) {
        (_, Ty::Null) | (Kind::Uuid, Ty::Uuid) | (Kind::Numeric38x12, Ty::Exact) => Ok(()),
        (Kind::Uuid, Ty::Plain) => bind_uuid(e, p),
        (Kind::Uuid, _) | (_, Ty::Uuid) => Err("UUID assignment requires a UUID source or explicit UUID text".into()),
        (Kind::Numeric38x12, _) | (_, Ty::Exact) => {
            Err("NUMERIC(38,12) assignment requires a declared exact decimal source or DECIMAL(text)".into())
        }
        (_, Ty::Plain) => Ok(()),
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
        return if used { Err("DECIMAL(text) is only available on a declared typed lab table".into()) } else { Ok(()) };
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
