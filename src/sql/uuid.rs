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
