//! Experimental exact, finite NUMERIC(38,12)-shaped arithmetic.
//!
//! The lab accepts only ASCII decimal notation with up to 12 explicit
//! fractional digits. No coercion, exponent, special value, or rounding.
//! This is not a PostgreSQL parser, SQL executor, or on-disk encoding.
#![forbid(unsafe_code)]

use core::{fmt, str::FromStr};

/// Total finite precision, including both whole and fractional digits.
pub const PRECISION: u32 = 38;
/// Exactly this many digits are used in canonical output.
pub const SCALE: u32 = 12;
const WHOLE_DIGITS: usize = (PRECISION - SCALE) as usize;
const UNIT: i128 = 10i128.pow(SCALE);
const MAX_SCALED: i128 = 10i128.pow(PRECISION) - 1;

/// Signed i128 at a fixed scale of 12. The field is private so every value
/// has scaled magnitude <= 10^38 - 1. In particular, zero has one encoding.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal38x12(i128);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecimalError {
    /// Not [+-]?[0-9]+(.[0-9]+)? with a literal decimal separator.
    InvalidSyntax,
    /// Fractional scale exceeds twelve; never round, even excess zeros.
    ScaleExceeded { actual: usize },
    /// Parsed magnitude or arithmetic result exceeds finite lab bounds.
    OutOfRange,
}

impl fmt::Display for DecimalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSyntax => f.write_str("expected an ASCII decimal literal"),
            Self::ScaleExceeded { actual } => write!(
                f, "fractional scale {actual} exceeds {SCALE}; rounding is disabled"
            ),
            Self::OutOfRange => f.write_str("outside the finite NUMERIC(38,12) lab range"),
        }
    }
}

impl std::error::Error for DecimalError {}

impl Decimal38x12 {
    pub const ZERO: Self = Self(0);
    pub const QUANTUM: Self = Self(1);
    pub const MAX: Self = Self(MAX_SCALED);
    pub const MIN: Self = Self(-MAX_SCALED);

    /// Wrap an exact scaled integer, not a raw/unscaled quantity.
    pub const fn from_scaled(value: i128) -> Result<Self, DecimalError> {
        if value < -MAX_SCALED || value > MAX_SCALED {
            Err(DecimalError::OutOfRange)
        } else {
            Ok(Self(value))
        }
    }

    /// Return the raw scaled integer without float conversion.
    pub const fn scaled(self) -> i128 {
        self.0
    }

    /// Add values exactly, rejecting both machine overflow and lab overflow.
    pub fn checked_add(self, rhs: Self) -> Result<Self, DecimalError> {
        Self::from_scaled(self.0.checked_add(rhs.0).ok_or(DecimalError::OutOfRange)?)
    }

    /// Subtract values exactly, rejecting both machine overflow and lab overflow.
    pub fn checked_sub(self, rhs: Self) -> Result<Self, DecimalError> {
        Self::from_scaled(self.0.checked_sub(rhs.0).ok_or(DecimalError::OutOfRange)?)
    }
}

fn ascii_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

// Input is known ASCII digits and at most 26 significant whole digits or
// 12 fractional digits; every intermediate magnitude is < 10^26.
fn fold_digits(s: &str) -> i128 {
    s.bytes().fold(0, |acc, digit| acc * 10 + i128::from(digit - b'0'))
}

impl FromStr for Decimal38x12 {
    type Err = DecimalError;

    fn from_str(source: &str) -> Result<Self, DecimalError> {
        let (body, negative) = match source.as_bytes().first() {
            Some(b'-') => (&source[1..], true),
            Some(b'+') => (&source[1..], false),
            _ => (source, false),
        };
        let (whole, fractional) = match body.split_once('.') {
            Some((w, f)) if ascii_digits(w) && ascii_digits(f) => (w, f),
            None if ascii_digits(body) => (body, ""),
            _ => return Err(DecimalError::InvalidSyntax),
        };
        if fractional.len() > SCALE as usize {
            return Err(DecimalError::ScaleExceeded { actual: fractional.len() });
        }
        let whole = whole.trim_start_matches('0');
        if whole.len() > WHOLE_DIGITS {
            return Err(DecimalError::OutOfRange);
        }
        // whole ≤ 10^26-1; fraction padded to 12 digits is ≤ 10^12-1.
        // Thus the combined magnitude is ≤ 10^38-1 (< i128::MAX).
        let padded = fold_digits(fractional) * 10i128.pow(SCALE - fractional.len() as u32);
        let magnitude = fold_digits(whole) * UNIT + padded;
        Self::from_scaled(if negative { -magnitude } else { magnitude })
    }
}

impl fmt::Display for Decimal38x12 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 < 0 {
            f.write_str("-")?;
        }
        let magnitude = self.0.unsigned_abs();
        let whole = magnitude / UNIT as u128;
        let fraction = magnitude % UNIT as u128;
        write!(f, "{whole}.{fraction:0width$}", width = SCALE as usize)
    }
}

impl fmt::Debug for Decimal38x12 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Decimal38x12({self})")
    }
}
