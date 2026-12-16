//! Typed maintenance failures. Preserve the synchronous Store API's original
//! io::Error kinds and wording; never infer safety by matching prose.
use std::{fmt, io};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointFailure {
    Budget,
    Busy,
    Cancelled,
    Stale,
    /// Proven private-output failure; no selected data touched.
    Io,
    /// Unselected artifact removal not confirmed; suspend maintenance.
    Cleanup,
    /// Broken invariants / data validation require operator intervention.
    Invariant,
    /// A disk transition may already have taken effect. Reopen for recovery.
    Ambiguous,
}

#[derive(Debug)]
struct Classified(CheckpointFailure, String);

impl fmt::Display for Classified {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.1)
    }
}
impl std::error::Error for Classified {}

impl CheckpointFailure {
    pub fn classify(error: &io::Error, poisoned: bool) -> Self {
        // Poison overrides even a superficially retryable OS error (for
        // example ENOSPC on the selector's final directory sync).
        if poisoned {
            return Self::Ambiguous;
        }
        if let Some(marker) = error.get_ref().and_then(|e| e.downcast_ref::<Classified>()) {
            return marker.0;
        }
        // A raw EIO might be from reading a selected page or sealed WAL.
        // Never allow a retry unless the producing code marks a safe path.
        Self::Invariant
    }

    pub fn is_fatal(self) -> bool {
        matches!(self, Self::Invariant | Self::Ambiguous)
    }

    pub(super) fn error(self, kind: io::ErrorKind, reason: &'static str) -> io::Error {
        io::Error::new(kind, Classified(self, reason.into()))
    }
}

pub(super) fn budget(reason: &'static str) -> io::Error {
    CheckpointFailure::Budget.error(io::ErrorKind::InvalidData, reason)
}

/// Call only at operations on a file created exclusively by this attempt.
/// Preserve typed limits/cancellation and malformed-data diagnostics.
pub(super) fn output(error: io::Error) -> io::Error {
    if error.get_ref().is_some_and(|e| e.is::<Classified>())
        || matches!(
            error.kind(),
            io::ErrorKind::InvalidData
                | io::ErrorKind::InvalidInput
                | io::ErrorKind::NotFound
                | io::ErrorKind::UnexpectedEof
        )
    {
        return error;
    }
    let class = if error.kind() == io::ErrorKind::AlreadyExists {
        CheckpointFailure::Cleanup
    } else {
        CheckpointFailure::Io
    };
    io::Error::new(error.kind(), Classified(class, error.to_string()))
}

pub(super) fn cleanup(error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        Classified(
            CheckpointFailure::Cleanup,
            format!("unselected artifact cleanup unverified: {error}"),
        ),
    )
}
