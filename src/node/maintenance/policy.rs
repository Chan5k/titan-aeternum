//! Checkpoint mode is never inferred from an environment variable's presence
//! alone. Unknown modes, overflowing budgets and ambiguous values fail startup.
use serde::Serialize;
use std::{env, io, path::Path, str::FromStr};
use titan::storage::{CheckpointBudget, Store};
use titan::tx::Engine;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Mode {
    Legacy,
    LegacySync,
    GenerationSync,
    Background,
}

pub(in crate::node) struct Policy {
    pub(super) mode: Mode,
    pub(super) budget: CheckpointBudget,
    pub(super) retirement_limit: u64,
    pub(super) threshold: u64,
    pub(super) debt_limit: u64,
    pub(super) retry_ms: u64,
    pub(super) cancel_ms: u64,
    allow_migration: bool,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

impl Policy {
    pub(in crate::node) fn load(id: u64) -> io::Result<Self> {
        Self::parse(id, |name| match env::var(name) {
            Ok(v) => Ok(Some(v)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(invalid(format!("{name} must be UTF-8"))),
        })
    }

    pub(super) fn parse(
        id: u64,
        read: impl Fn(&str) -> io::Result<Option<String>>,
    ) -> io::Result<Self> {
        let mode = match read("TITAN_CHECKPOINT_MODE")?
            .as_deref()
            .unwrap_or("legacy")
        {
            "legacy" => Mode::Legacy,
            "legacy-sync" => Mode::LegacySync,
            "generation-sync" => Mode::GenerationSync,
            "background" => Mode::Background,
            _ => return Err(invalid("unknown TITAN_CHECKPOINT_MODE")),
        };
        let mut p = Policy {
            mode,
            threshold: (128 + (id % 7) * 4) << 20,
            budget: CheckpointBudget::default(),
            retirement_limit: 2 << 30,
            retry_ms: 1000,
            cancel_ms: 0,
            debt_limit: 0,
            allow_migration: false,
        };
        if mode == Mode::Legacy {
            return Ok(p);
        }
        fn number<T: FromStr>(name: &str, value: Option<String>, fallback: T) -> io::Result<T> {
            match value {
                Some(s) if !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()) => s
                    .parse()
                    .map_err(|_| invalid(format!("out of range: {name}"))),
                Some(_) => Err(invalid(format!("expected unsigned integer: {name}"))),
                None => Ok(fallback),
            }
        }
        macro_rules! opt {
            ($key:literal, $default:expr) => {{
                let name = concat!("TITAN_CHECKPOINT_", $key);
                number(name, read(name)?, $default)?
            }};
        }
        p.threshold = opt!("THRESHOLD_BYTES", p.threshold);
        // Watermark only for new local proposals, NOT a WAL-size guarantee.
        // Committed, already queued and follower work must still be applied.
        p.debt_limit = opt!(
            "MAX_DEBT_BYTES",
            if p.threshold == 0 {
                0
            } else {
                p.threshold.max(192 << 20)
            }
        );
        if p.debt_limit != 0 && (p.threshold == 0 || p.threshold > p.debt_limit) {
            return Err(invalid(
                "debt watermark requires a nonzero threshold at or below it",
            ));
        }
        if mode == Mode::LegacySync {
            return Ok(p);
        }
        p.allow_migration = match read("TITAN_CHECKPOINT_ALLOW_MIGRATION")?.as_deref() {
            None | Some("0") => false,
            Some("1") => true,
            _ => return Err(invalid("TITAN_CHECKPOINT_ALLOW_MIGRATION expects 0 or 1")),
        };
        if mode == Mode::Background {
            // Reserve one slot through reclamation, never two simultaneous
            // captures. Refuse unsupported inventory instead of silently clamping.
            if opt!("MAX_WORKERS", 1u32) != 1 || opt!("RETIRE_LIMIT", 1u32) != 1 {
                return Err(invalid(
                    "background mode requires MAX_WORKERS=1 and RETIRE_LIMIT=1",
                ));
            }
            p.cancel_ms = opt!("CANCEL_MS", p.cancel_ms);
        }
        p.retry_ms = opt!("RETRY_MS", p.retry_ms);
        if p.retry_ms == 0 {
            return Err(invalid("TITAN_CHECKPOINT_RETRY_MS must be positive"));
        }
        p.retirement_limit = opt!("RETIRE_BYTES", p.retirement_limit);
        let b = &mut p.budget;
        b.max_prefix_bytes = opt!("MAX_PREFIX_BYTES", b.max_prefix_bytes);
        b.max_frames = opt!("MAX_FRAMES", b.max_frames);
        b.max_frame_bytes = opt!("MAX_FRAME_BYTES", b.max_frame_bytes);
        b.max_value_bytes = opt!("MAX_VALUE_BYTES", b.max_value_bytes);
        b.max_changed_keys = opt!("MAX_CHANGED_KEYS", b.max_changed_keys);
        b.max_changed_bytes = opt!("MAX_CHANGED_BYTES", b.max_changed_bytes);
        b.max_index_bytes = opt!("MAX_INDEX_BYTES", b.max_index_bytes);
        b.max_staging_bytes = opt!("MAX_STAGING_BYTES", b.max_staging_bytes);
        b.max_suffix_bytes = opt!("MAX_SUFFIX_BYTES", b.max_suffix_bytes);
        b.max_suffix_frames = opt!("MAX_SUFFIX_FRAMES", b.max_suffix_frames);
        b.max_suffix_effects = opt!("MAX_SUFFIX_EFFECTS", b.max_suffix_effects);
        Ok(p)
    }

    /// The caller owns node.lock and has not opened the listener. Never run
    /// legacy checkpoint code against a generation selector, even for benchmarks.
    pub(in crate::node) fn preflight(&self, path: &Path) -> io::Result<()> {
        if self.mode == Mode::LegacySync
            && path.try_exists()?
            && Store::has_checkpoint_generations(path)?
        {
            return Err(invalid("legacy-sync does not support a generation store"));
        }
        Ok(())
    }

    pub(super) fn configure(&self, engine: &mut Engine) -> io::Result<()> {
        let status = engine.checkpoint_status();
        match self.mode {
            Mode::Legacy => Ok(()), // open in place; never downgrade an existing selector
            Mode::LegacySync if status.generations_enabled =>
                Err(invalid("legacy-sync does not support a generation store")),
            Mode::LegacySync => Ok(()),
            _ if status.generations_enabled => Ok(()),
            _ if status.sequence > 0 && !self.allow_migration => Err(invalid(
                "nonempty legacy Store: verify an offline backup before setting TITAN_CHECKPOINT_ALLOW_MIGRATION=1",
            )),
            _ => engine.enable_checkpoint_generations(),
        }
    }
}
