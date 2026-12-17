//! Scalar SQL binding/evaluation. Three-valued Boolean logic and integer
//! overflow are explicit. No direct conversions to Boolean from strings.
use super::*;

pub(super) fn real(v: f64) -> R<V> {
    serde_json::Number::from_f64(v)
        .map(V::Number)
        .ok_or("non-finite result".into())
}
pub(super) fn number(v: &V) -> R<f64> {
    v.as_f64().ok_or("number required".into())
}

pub(super) fn arith(op: &str, a: &V, b: &V) -> R<V> {
    if a.is_null() || b.is_null() {
        return Ok(V::Null);
    }
    if let (Some(i), Some(j)) = (a.as_i64(), b.as_i64()) {
        if j == 0 && matches!(op, "/" | "%") {
            return Err("division by zero".into());
        }
        let n = match op {
            "+" => i.checked_add(j),
            "-" => i.checked_sub(j),
            "*" => i.checked_mul(j),
            "/" => i.checked_div(j),
            // PostgreSQL returns zero here; checked_rem rejects MIN % -1
            // because the quotient, not the mathematical remainder, overflows.
            "%" if j == -1 => Some(0),
            "%" => i.checked_rem(j),
            _ => return Err("invalid arithmetic".into()),
        };
        return n.map(V::from).ok_or("integer overflow".into());
    }
    if cfg!(feature = "convergence-typed-sql-lab") && (a.is_object() || b.is_object()) {
        return decimal::arithmetic(op, a, b);
    }
    let (x, y) = (number(a)?, number(b)?);
    if y == 0.0 && matches!(op, "/" | "%") {
        return Err("division by zero".into());
    }
    real(match op {
        "+" => x + y,
        "-" => x - y,
        "*" => x * y,
        "/" => x / y,
        "%" => x % y,
        _ => return Err("invalid operator".into()),
    })
}

fn int_float(i: i64, f: f64) -> Ordering {
    if f >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    if f < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    i.cmp(&(f as i64))
        .then_with(|| 0.0_f64.partial_cmp(&f.fract()).unwrap_or(Ordering::Equal))
}
/// Total order for sorting. Boolean comparisons return NULL before reaching
/// this function for NULL operands. ASC sorts NULL last, DESC first.
pub(super) fn cmp(a: &V, b: &V) -> R<Ordering> {
    use Ordering::*;
    match (a, b) {
        (V::Null, V::Null) => Ok(Equal),
        (V::Null, _) => Ok(Greater),
        (_, V::Null) => Ok(Less),
        (V::Bool(x), V::Bool(y)) => Ok(x.cmp(y)),
        (V::String(x), V::String(y)) => Ok(x.cmp(y)),
        #[cfg(feature = "convergence-typed-sql-lab")]
        (V::Object(_), V::Object(_)) => {
            if let (Some(x), Some(y)) = (uuid::payload(a), uuid::payload(b)) {
                Ok(x.cmp(y))
            } else if let (Some(x), Some(y)) = (decimal::get(a), decimal::get(b)) {
                Ok(x.cmp(&y))
            } else {
                Err("incompatible comparison".into())
            }
        },
        (V::Number(_), V::Number(_)) => match (a.as_i64(), b.as_i64()) {
            (Some(i), Some(j)) => Ok(i.cmp(&j)),
            (Some(i), None) => Ok(int_float(i, number(b)?)),
            (None, Some(j)) => Ok(int_float(j, number(a)?).reverse()),
            (None, None) => number(a)?
                .partial_cmp(&number(b)?)
                .ok_or("unordered number".into()),
        },
        _ => Err("incompatible comparison".into()),
    }
}

/// Lexicographical order of encoded keys matches SQL order within each type.
pub(super) fn encode(v: &V) -> String {
    match v {
        V::String(s) => format!("s{s}"),
        #[cfg(feature = "convergence-typed-sql-lab")]
        V::Object(_) if uuid::payload(v).is_some() => format!("u{}", uuid::payload(v).unwrap()),
        V::Bool(x) => if *x { "t" } else { "f" }.into(),
        V::Number(n) => {
            if let Some(i) = n.as_i64() {
                format!("i{:016x}", (i as u64) ^ (1 << 63))
            } else {
                let f = n.as_f64().unwrap_or_default();
                let bits = if f == 0.0 { 0 } else { f.to_bits() };
                let sorted = if bits >> 63 == 1 {
                    !bits
                } else {
                    bits ^ (1 << 63)
                };
                format!("r{sorted:016x}")
            }
        }
        _ => "n".into(),
    }
}

pub(super) fn bind(e: &mut Expr, cols: &[(String, String)], params: &[V], agg: bool) -> R<()> {
    use Expr::*;
    match e {
        Col(t, n) => {
            let mut matching = cols
                .iter()
                .enumerate()
                .filter(|(_, (table, name))| n == name && t.as_ref().is_none_or(|a| a == table));
            let (idx, _) = matching
                .next()
                .ok_or_else(|| format!("unknown column {n}"))?;
            if matching.next().is_some() {
                return Err(format!("ambiguous column {n}"));
            }
            *e = Slot(idx)
        }
        Param(i) => {
            *e = Lit(params
                .get(*i)
                .ok_or_else(|| format!("missing parameter {}", *i + 1))?
                .clone())
        }
        Star(_) => return Err("unexpected *".into()),
        Agg(fun, arg) if agg => {
            if fun != "count" || !matches!(**arg, Star(None)) {
                bind(arg, cols, params, false)?
            }
        }
        Agg(..) => return Err("aggregate in non-aggregate context".into()),
        Op(_, args) => {
            for a in args {
                bind(a, cols, params, agg)?
            }
        }
        Set(a, _) => bind(a, cols, params, agg)?,
        Slot(_) | Lit(_) => (),
        _ => return Err("subqueries supported only in SELECT".into()),
    }
    Ok(())
}

pub(super) fn boolean(v: &V) -> R<Option<bool>> {
    match v {
        V::Bool(b) => Ok(Some(*b)),
        V::Null => Ok(None),
        _ => Err("expected boolean".into()),
    }
}
pub(super) fn passes(e: Option<&Expr>, row: &[V], group: Option<&[Row]>) -> R<bool> {
    if let Some(e) = e {
        Ok(boolean(&eval(e, row, group)?)? == Some(true))
    } else {
        Ok(true)
    }
}

fn member(x: &V, items: &[V]) -> R<V> {
    let mut null = false;
    for y in items {
        if x.is_null() || y.is_null() {
            null = true;
            continue;
        }
        if cmp(x, y)?.is_eq() {
            return Ok(V::Bool(true));
        }
    }
    Ok(if null { V::Null } else { V::Bool(false) })
}

fn aggregate(fun: &str, arg: &Expr, rows: &[Row]) -> R<V> {
    if matches!(arg, Expr::Star(None)) {
        return Ok(V::from(rows.len() as i64));
    }
    let mut n = 0i64;
    let mut result = V::Null;
    // At most usize::MAX signed values fit in a Row slice. On 64-bit
    // platforms the exact total therefore fits i128, including cancellation.
    let mut integral_sum = 0i128;
    for row in rows {
        let val = eval(arg, row, None)?;
        if val.is_null() {
            continue;
        }
        n += 1;
        match fun {
            "sum" | "avg" => {
                if result.is_null() {
                    if let Some(i) = val.as_i64() {
                        integral_sum += i as i128;
                        continue;
                    }
                    result = real(integral_sum as f64)?;
                }
                result = arith("+", &result, &val)?;
            }
            "min" | "max" => {
                if result.is_null()
                    || (if fun == "min" {
                        cmp(&val, &result)?.is_lt()
                    } else {
                        cmp(&val, &result)?.is_gt()
                    })
                {
                    result = val
                }
            }
            "count" => (),
            _ => return Err("unknown aggregate".into()),
        }
    }
    match fun {
        "count" => Ok(n.into()),
        "avg" if n > 0 && result.is_null() => real(integral_sum as f64 / n as f64),
        "avg" if n > 0 => real(number(&result)? / n as f64),
        "sum" if n > 0 && result.is_null() => i64::try_from(integral_sum)
            .map(V::from)
            .map_err(|_| "integer overflow".into()),
        _ => Ok(result),
    }
}

pub(super) fn eval(e: &Expr, row: &[V], group: Option<&[Row]>) -> R<V> {
    use Expr::*;
    match e {
        Lit(v) => Ok(v.clone()),
        Slot(i) => row.get(*i).cloned().ok_or("missing field".into()),
        Agg(fun, arg) => aggregate(fun, arg, group.ok_or("aggregate outside group")?),
        Set(a, items) => member(&eval(a, row, group)?, items),
        Op(op, args) => {
            let a = eval(&args[0], row, group)?;
            match op.as_str() {
                decimal::CONSTRUCTOR => return Err("unbound exact decimal constructor".into()),
                "isnull" => return Ok(a.is_null().into()),
                "notnull" => return Ok((!a.is_null()).into()),
                "not" => return Ok(boolean(&a)?.map(|x| V::Bool(!x)).unwrap_or(V::Null)),
                "and" | "or" => {
                    let short = op == "or";
                    let x = boolean(&a)?;
                    if x == Some(short) {
                        return Ok(short.into());
                    }
                    let y = boolean(&eval(&args[1], row, group)?)?;
                    return Ok(if y == Some(short) {
                        short.into()
                    } else if x.is_none() || y.is_none() {
                        V::Null
                    } else {
                        (!short).into()
                    });
                }
                "in" => {
                    let items = args[1..]
                        .iter()
                        .map(|arg| eval(arg, row, group))
                        .collect::<R<Vec<_>>>()?;
                    return member(&a, &items);
                }
                _ => (),
            }
            let b = eval(&args[1], row, group)?;
            if a.is_null() || b.is_null() {
                return Ok(V::Null);
            }
            if matches!(op.as_str(), "+" | "-" | "*" | "/" | "%") {
                return arith(op, &a, &b);
            }
            let ord = cmp(&a, &b)?;
            Ok(V::Bool(match op.as_str() {
                "=" => ord.is_eq(),
                "!=" | "<>" => !ord.is_eq(),
                "<" => ord.is_lt(),
                "<=" => ord.is_le(),
                ">" => ord.is_gt(),
                ">=" => ord.is_ge(),
                _ => return Err("invalid comparison".into()),
            }))
        }
        _ => Err("expression not bound".into()),
    }
}
