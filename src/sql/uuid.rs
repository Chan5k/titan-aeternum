//! Native UUID v1: distinct schema, tagged 128-bit payload and ordered index keys.
//! Ordinary SQL clients supply/receive text; text columns remain a different type.
use super::*;

const TAG: &str = "$uuid";

fn nibble(x: u8) -> Option<u8> {
    match x {
        b'0'..=b'9' => Some(x - b'0'),
        b'a'..=b'f' => Some(x - b'a' + 10),
        b'A'..=b'F' => Some(x - b'A' + 10),
        _ => None,
    }
}

/// Parse sixteen octets. Accept optional braces, case, and optional hyphens
/// after each complete four-hex-digit group, never trailing or doubled.
fn parse_bytes(s: &str) -> Option<[u8; 16]> {
    let a = if s.starts_with('{') { s.strip_prefix('{')?.strip_suffix('}')? } else { s };
    let a = a.as_bytes();
    let mut at = 0;
    let mut out = [0;16];
    for (i, dst) in out.iter_mut().enumerate() {
        *dst = (nibble(*a.get(at)?)? << 4) | nibble(*a.get(at+1)?)?;
        at += 2;
        if i < 15 && i % 2 == 1 && a.get(at) == Some(&b'-') { at += 1; }
    }
    (at == a.len()).then_some(out)
}

pub(super) fn payload(v: &V) -> Option<&str> {
    let o = v.as_object()?;
    if o.len() != 1 { return None }
    let h = o.get(TAG)?.as_str()?;
    (h.len() == 32 && h.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))).then_some(h)
}

pub(super) fn clean(v: V) -> R<V> {
    if payload(&v).is_some() { return Ok(v); }
    let b = v.as_str().and_then(parse_bytes).ok_or("invalid UUID: expected 128 hexadecimal bits")?;
    const HEX: &[u8;16] = b"0123456789abcdef";
    let mut h = String::with_capacity(32);
    for x in b { h.push(HEX[(x >> 4) as usize] as char); h.push(HEX[(x & 15) as usize] as char); }
    Ok(json!({ "$uuid": h }))
}

pub(super) fn wire(v: &mut V) {
    if let Some(h) = payload(v) {
        *v = V::String(format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32]));
    }
}

pub(super) fn present(t: &Table) -> bool { cfg!(feature = "convergence-uuid-lab") && t.cols.iter().any(|c| c.kind == Kind::Uuid) }

fn nested(e: &Expr, db: &Database) -> bool {
    match e {
        Expr::Sub(q) => uses(q, db),
        Expr::In(x, q) => nested(x, db) || uses(q, db),
        Expr::Op(_, args) => args.iter().any(|a| nested(a, db)),
        Expr::Set(a, _) | Expr::Agg(_, a) => nested(a, db),
        _ => false,
    }
}

fn uses(q: &Query, db: &Database) -> bool {
    q.from.iter().any(|f| {
        let base = match &f.source {
            Source::Table(name) => db.tables.get(name).is_some_and(|t| present(t)),
            Source::Derived(sub) => uses(sub, db),
        };
        base || f.on.as_ref().is_some_and(|e| nested(e, db))
    }) || q.ctes.iter().any(|(_, sub)| uses(sub, db))
       || q.fields.iter().map(|(e, _)| e).chain(&q.filter).chain(&q.group).chain(&q.having)
           .chain(q.order.iter().map(|(e, _)| e)).chain(&q.limit).chain(&q.offset).any(|e| nested(e, db))
}

fn colkind(e: &Expr, t: &Table, alias: &str) -> R<Option<Kind>> {
    match e {
        Expr::Col(a, n) if a.as_deref().is_none_or(|a| a == alias) => Ok(Some(t.cols[t.column(n)?].kind)),
        Expr::Col(..) => Err("unknown relation in UUID expression".into()),
        Expr::Lit(_) | Expr::Param(_) => Ok(None),
        _ => Err("unsupported expression in native UUID v1".into()),
    }
}

fn coerce(e: &mut Expr, params: &[V]) -> R<()> {
    let v = match e {
        Expr::Lit(v) => v.clone(),
        Expr::Param(i) => params.get(*i).ok_or("missing UUID parameter")?.clone(),
        _ => return Err("UUID operand needs a UUID column or a UUID literal/parameter".into()),
    };
    *e = Expr::Lit(if v.is_null() { V::Null } else { clean(v)? });
    Ok(())
}

fn predicate(e: &mut Expr, t: &Table, alias: &str, params: &[V]) -> R<()> {
    let Expr::Op(op, args) = e else { return Err("unsupported UUID-table predicate".into()); };
    match (op.as_str(), args.as_mut_slice()) {
        ("and" | "or", [a,b]) => { predicate(a,t,alias,params)?; predicate(b,t,alias,params) }
        ("not", [a]) => predicate(a,t,alias,params),
        ("isnull" | "notnull", [a]) => { colkind(a,t,alias)?; Ok(()) }
        ("=" | "!=" | "<>" | "<" | ">" | "<=" | ">=", [a,b]) => {
            let (ak,bk)=(colkind(a,t,alias)?, colkind(b,t,alias)?);
            match (ak,bk) {
                (Some(Kind::Uuid),None) => coerce(b,params),
                (None,Some(Kind::Uuid)) => coerce(a,params),
                (Some(Kind::Uuid),Some(Kind::Uuid)) => Ok(()),
                (Some(Kind::Uuid),_) | (_,Some(Kind::Uuid)) => Err("UUID and non-UUID columns cannot be implicitly compared".into()),
                _ => Ok(()),
            }
        }
        _ => Err("unsupported predicate in native UUID v1".into()),
    }
}

/// This is a declared, intentionally small SQL surface. Until all executors
/// have a typed binder, reject joins/derived views/expressions on UUID tables
/// before opening rows, including empty tables. Never silently compare text.
pub(super) fn read_guard(q: &mut Query, db: &Database, params: &[V]) -> R<bool> {
    if !uses(q,db) { return Ok(false) }
    let [from]=q.from.as_slice() else { return Err("UUID v1 requires one base table".into()) };
    let Source::Table(name)=&from.source else { return Err("unsupported UUID derived table".into()) };
    let t=db.table(name)?;
    if !present(t) || !q.ctes.is_empty() || from.on.is_some() || from.left || !q.group.is_empty() || q.having.is_some()
        || q.distinct || q.limit.as_ref().is_some_and(|e| !matches!(e,Expr::Param(_)|Expr::Lit(_)))
        || q.offset.as_ref().is_some_and(|e| !matches!(e,Expr::Param(_)|Expr::Lit(_))) {
        return Err("unsupported query shape in native UUID v1".into())
    }
    for (e,_) in &q.fields {
        match e {
            Expr::Col(..) => { colkind(e,t,&from.alias)?; }
            Expr::Star(a) if a.as_deref().is_none_or(|a| a==from.alias) => (),
            Expr::Agg(f,arg) if f=="count" && matches!(arg.as_ref(),Expr::Star(None)) => (),
            _ => return Err("unsupported projection in native UUID v1".into()),
        }
    }
    for (e,_) in &q.order {
        if !matches!(e,Expr::Col(..)) { return Err("UUID v1 ORDER BY requires a source column".into()); }
        colkind(e,t,&from.alias)?;
    }
    if let Some(e)=&mut q.filter { predicate(e,t,&from.alias,params)?; }
    Ok(true)
}

pub(super) fn dml_guard(stmt: &mut Stmt, db: &Database, params: &[V]) -> R<()> {
    let name = match stmt {
        Stmt::Insert(n,_,_) | Stmt::Update(n,_,_) | Stmt::Delete(n,_) => n.clone(),
        _ => return Ok(()),
    };
    let t = db.table(&name)?;
    if !present(t) { return Ok(()) }
    fn assign(e: &mut Expr, c: Kind, t: &Table, name: &str, params: &[V]) -> R<()> {
        let k=colkind(e,t,name)?;
        match (c,k) {
            (Kind::Uuid, None) => coerce(e,params),
            (Kind::Uuid, Some(Kind::Uuid)) => Ok(()),
            (Kind::Uuid, _) | (_, Some(Kind::Uuid)) => Err("UUID assignment requires a matching declared type".into()),
            _ => Ok(()),
        }
    }
    match stmt {
        Stmt::Insert(_, fields, rows) => {
            let pos=if fields.is_empty() { (0..t.cols.len()).collect() } else { indices(t,fields)? };
            for row in rows {
                if row.len()!=pos.len() { return Err("INSERT arity mismatch".into()); }
                for (e,&i) in row.iter_mut().zip(&pos) { assign(e,t.cols[i].kind,t,&name,params)?; }
            }
        }
        Stmt::Update(_, set, pred) => {
            for (field,e) in set { assign(e,t.cols[t.column(field)?].kind,t,&name,params)?; }
            if let Some(e)=pred { predicate(e,t,&name,params)?; }
        }
        Stmt::Delete(_, pred) => { if let Some(e)=pred { predicate(e,t,&name,params)?; } }
        _ => unreachable!(),
    }
    Ok(())
}
