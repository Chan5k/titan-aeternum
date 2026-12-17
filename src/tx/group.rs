//! Ordered private application after Raft commit. Consuming the only Engine
//! prevents observing a staged image on errors, panics or cancellation.
use super::{bad, Engine, Outcome};
use serde_json::Value;
use std::io;

impl Engine {
    /// Apply contiguous, already committed guarded commands in order. Never
    /// return the Engine, outcomes or a reusable handle after any fatal error.
    /// On failure reopen under exclusive ownership and replay the missing
    /// suffix from the journal, which **must already be durable**.
    pub fn apply_group(
        mut self,
        first: u64,
        commands: &[&Value],
        frame_bytes: usize,
    ) -> io::Result<(Self, Vec<Outcome>)> {
        self.unsupported_in_lab()?;
        if !(2..=128).contains(&commands.len())
            || self.applied_index().checked_add(1) != Some(first)
            || first.checked_add(commands.len() as u64 - 1).is_none()
            || commands.iter().any(|cmd| cmd["guarded_request"] != true)
        {
            return Err(bad("invalid guarded group or applied boundary"));
        }
        let mut results = Vec::with_capacity(commands.len());
        self.store.begin_group(frame_bytes)?;
        for (offset, cmd) in commands.iter().enumerate() {
            let at = first + offset as u64;
            results.push(self.apply(at, cmd)?);
            if self.applied_index() != at {
                return Err(bad("group command did not advance applied index"));
            }
        }
        self.store.finish_group()?;
        // A per-command Store duration would misattribute the shared sync.
        self.last_apply = None;
        Ok((self, results))
    }
}
