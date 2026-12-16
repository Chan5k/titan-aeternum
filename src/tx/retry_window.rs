//! Guarded request IDs for a fixed-size, FIFO receipt cache.
//!
//! The opt-in ID embeds an absolute Raft apply index, not a TTL. Retransmit
//! the exact ID AND body. A new deadline changes the identity. After expiry
//! a client that lost its ACK must reconcile with committed state; it must
//! not generate a new ID to retry an unresolved mutation.
//!
//! The engine must resolve and validate the ID, then replay any matching
//! cached result using the existing command hash. On cache miss, require
//! admit_new(index) before any statement effect or receipt insertion.
//! "Expired" means not executed by this entry, not that a past execution
//! never happened. No expiry decision in this module reads a clock.
//!
//! Safety bound: with capacity 128, eviction requires at least 128 newer
//! receipts. The engine inserts at most one per applied entry, so the first
//! index capable of eviction is original+128. An accepted deadline is at
//! most original+127. A live receipt therefore cannot be lost to normal
//! FIFO eviction. This assumes the same durable cache (including all live
//! receipts during checkpoint, snapshot, restart and leadership change),
//! the same authenticated identity scope, and like-version enforcement;
//! it does not hold across a receipt reset, rollback, restore into another
//! group, or mixed binaries lacking the guard.

use std::{error::Error, fmt};

/// Use as the actual receipt count bound; do not lower or vary independently.
pub const RECEIPT_CAPACITY: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuardError {
    Malformed,
    InvalidScopeHash,
    Expired,
    WindowTooFar,
}

impl GuardError {
    /// Stable error identifiers. No request IDs or credentials appear here.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Malformed => "REQUEST_ID_MALFORMED",
            Self::InvalidScopeHash => "REQUEST_ID_INVALID_SCOPE_HASH",
            Self::Expired => "REQUEST_EXPIRED",
            Self::WindowTooFar => "REQUEST_ID_WINDOW_TOO_FAR",
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::Malformed => "expected r1.<canonical u64>.<32 lowercase hex> request ID",
            Self::InvalidScopeHash => {
                "expected a scoped request hash of 64 lowercase hex characters"
            }
            Self::Expired => "request ID expired; reconcile the original outcome before any retry",
            Self::WindowTooFar => "request ID deadline is outside the maximum bounded apply window",
        }
    }
}

impl fmt::Display for GuardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl Error for GuardError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryWindow<'a> {
    valid_through: u64,
    nonce: &'a str,
}

impl<'a> RetryWindow<'a> {
    pub const fn valid_through(self) -> u64 {
        self.valid_through
    }

    pub const fn nonce(self) -> &'a str {
        self.nonce
    }

    /// Check only a cache miss. An existing retained receipt may be replayed
    /// after the deadline, provided the ID/body match as usual.
    pub fn admit_new(self, apply_index: u64) -> Result<(), GuardError> {
        match self.valid_through.checked_sub(apply_index) {
            None => Err(GuardError::Expired),
            Some(distance) if distance < RECEIPT_CAPACITY as u64 => Ok(()),
            Some(_) => Err(GuardError::WindowTooFar),
        }
    }
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn parse(id: &str, scoped: bool) -> Result<Option<RetryWindow<'_>>, GuardError> {
    let Some(tag) = id.strip_prefix("r1.") else {
        return if id == "r1" {
            Err(GuardError::Malformed)
        } else {
            Ok(None)
        };
    };
    let (index, nonce) = tag.split_once('.').ok_or(GuardError::Malformed)?;
    if index.is_empty()
        || index.len() > 20
        || (index.len() > 1 && index.starts_with('0'))
        || !index.bytes().all(|b| b.is_ascii_digit())
        || !(lower_hex(nonce, 32) || scoped && lower_hex(nonce, 64))
    {
        return Err(GuardError::Malformed);
    }
    let valid_through = index.parse::<u64>().map_err(|_| GuardError::Malformed)?;
    Ok(Some(RetryWindow {
        valid_through,
        nonce,
    }))
}

/// Client input. A 64-hex internal scoped nonce is never accepted at ingress.
pub fn parse_public(id: &str) -> Result<Option<RetryWindow<'_>>, GuardError> {
    parse(id, false)
}

/// Authenticated, replicated engine input. Accepts both the canonical public
/// ID and the 64-hex internal form. Never use as an untrusted ingress parser.
pub fn parse_internal(id: &str) -> Result<Option<RetryWindow<'_>>, GuardError> {
    parse(id, true)
}

/// Encode an already computed 256-bit lowercase-hex scope hash for an
/// authenticated identity. The caller must compute it over a
/// domain-separated, unambiguous encoding of stable role and the original
/// full ID; this helper does not hash or authenticate anything. An existing
/// legacy scoping path handles Ok(None).
pub fn scope_public(id: &str, hash_hex: &str) -> Result<Option<String>, GuardError> {
    let Some(window) = parse_public(id)? else {
        return Ok(None);
    };
    if !lower_hex(hash_hex, 64) {
        return Err(GuardError::InvalidScopeHash);
    }
    Ok(Some(format!("r1.{}.{hash_hex}", window.valid_through)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    const NONCE: &str = "0123456789abcdef0123456789abcdef";
    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn public_and_internal_parse_canonical_ids_and_legacy_is_not_reserved() {
        for deadline in [0, 1, 128, 1_000_000, u64::MAX] {
            let tag = format!("r1.{deadline}.{NONCE}");
            let guard = parse_public(&tag).unwrap().unwrap();
            assert_eq!(parse_internal(&tag), Ok(Some(guard)));
            assert_eq!((guard.valid_through(), guard.nonce()), (deadline, NONCE));
        }
        // This helper only classifies the prefix. Existing tag validation
        // still decides whether an unguarded string is legal.
        for legacy in ["legacy", "writer:557", "r10.1.a", "r1-other", "R1.1.c", ""] {
            assert_eq!(parse_public(legacy), Ok(None));
            assert_eq!(parse_internal(legacy), Ok(None));
        }
    }

    #[test]
    fn reserved_malformed_tags_cannot_fall_back_to_legacy() {
        for id in [
            "r1".to_owned(),
            "r1.".into(),
            format!("r1..{NONCE}"),
            format!("r1.1.{NONCE}.extra"),
            format!("r1.18446744073709551616.{NONCE}"),
            format!("r1.999999999999999999999.{NONCE}"),
            format!("r1.01.{NONCE}"),
            format!("r1.00.{NONCE}"),
            format!("r1.-1.{NONCE}"),
            format!("r1.+1.{NONCE}"),
            format!("r1.1 .{NONCE}"),
            format!("r1.２.{NONCE}"),
            format!("r1.1.{}", NONCE.to_ascii_uppercase()),
            format!("r1.1.{}x", &NONCE[..31]),
            format!("r1.1.{}", &NONCE[..31]),
            format!("r1.1.{NONCE}🚫"),
            format!("r1.1.{NONCE}\n"),
            format!("r1.1.{NONCE}{NONCE}f"),
        ] {
            assert_eq!(parse_public(&id), Err(GuardError::Malformed), "{id:?}");
            assert_eq!(parse_internal(&id), Err(GuardError::Malformed), "{id:?}");
        }
        assert_eq!(
            parse_public(&format!("r1.1.{HASH}")),
            Err(GuardError::Malformed)
        );
    }

    #[test]
    fn scope_keeps_deadline_but_is_not_accepted_as_client_nonce() {
        let tag = format!("r1.{}.{NONCE}", u64::MAX);
        let scoped = scope_public(&tag, HASH).unwrap().unwrap();
        assert_eq!(scoped, format!("r1.{}.{HASH}", u64::MAX));
        assert_eq!(parse_public(&scoped), Err(GuardError::Malformed));
        let guard = parse_internal(&scoped).unwrap().unwrap();
        assert_eq!((guard.valid_through(), guard.nonce()), (u64::MAX, HASH));
        assert_eq!(scope_public("unguarded", HASH), Ok(None));
        assert_eq!(scope_public("r1.", HASH), Err(GuardError::Malformed));
        for hash in [
            String::new(),
            NONCE.into(),
            HASH.to_ascii_uppercase(),
            format!("{HASH}."),
        ] {
            assert_eq!(scope_public(&tag, &hash), Err(GuardError::InvalidScopeHash));
        }
    }

    fn check(deadline: u64, apply_index: u64) -> Result<(), GuardError> {
        parse_public(&format!("r1.{deadline}.{NONCE}"))
            .unwrap()
            .unwrap()
            .admit_new(apply_index)
    }

    #[test]
    fn inclusive_window_does_not_wrap() {
        assert_eq!(check(0, 1), Err(GuardError::Expired));
        assert_eq!(check(99, 100), Err(GuardError::Expired));
        assert_eq!(check(100, 100), Ok(()));
        assert_eq!(check(227, 100), Ok(()));
        assert_eq!(check(228, 100), Err(GuardError::WindowTooFar));
        assert_eq!(check(u64::MAX, 1), Err(GuardError::WindowTooFar));
        assert_eq!(
            check(u64::MAX, u64::MAX - 128),
            Err(GuardError::WindowTooFar)
        );
        assert_eq!(check(u64::MAX, u64::MAX - 127), Ok(()));
        assert_eq!(check(u64::MAX, u64::MAX), Ok(()));
        assert_eq!(check(u64::MAX - 1, u64::MAX), Err(GuardError::Expired));
    }

    #[test]
    fn maximum_receipt_pressure_retains_until_first_expired_apply() {
        let start = 1000;
        let deadline = start + RECEIPT_CAPACITY as u64 - 1;
        assert_eq!(check(deadline, start), Ok(()));
        let mut fifo = ((start - RECEIPT_CAPACITY as u64)..start).collect::<VecDeque<_>>();
        let insert = |fifo: &mut VecDeque<u64>, next| {
            assert_eq!(fifo.len(), RECEIPT_CAPACITY);
            fifo.pop_front();
            fifo.push_back(next);
        };
        insert(&mut fifo, start);
        for at in start + 1..=deadline {
            insert(&mut fifo, at);
            assert!(fifo.contains(&start));
        }
        // The next entry can evict, at which point any new apply of the
        // first identity is already expired.
        insert(&mut fifo, deadline + 1);
        assert!(!fifo.contains(&start));
        assert_eq!(check(deadline, deadline + 1), Err(GuardError::Expired));
    }
}
