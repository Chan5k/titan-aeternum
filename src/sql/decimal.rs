//! Exact finite decimal codec. SQL typing and constructor admission live in typed.rs.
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

pub(super) fn input(raw: &V) -> R<V> {
    let text = raw.as_str().ok_or("DECIMAL requires text; numbers are not coerced")?;
    let value = text.parse::<Decimal>().map_err(|e| e.to_string())?;
    Ok(cell(value))
}
