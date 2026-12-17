//! Serving Engine checkpoint orchestration. The actor owns this state and all
//! Store authority. One slot covers capture -> build -> select -> retire. No
//! maintenance policy decision is made on the committed apply path.
mod policy;
mod worker;

use super::{error, ok, role, Node};
use policy::Mode;
pub(super) use policy::Policy;
use serde::Serialize;
use serde_json::{json, Value};
use std::io;
use std::time::{Duration, Instant};
use titan::storage::{CheckpointFailure as Failure, CheckpointResult};
use titan::tx::Engine;
use tokio::sync::oneshot;
use worker::{Completion, Job, Output, Worker};

// Bound repeated rotation/cap retries, even for an unchanged sealed prefix.
// Recovery verifies selected files and reclaims eligible orphans on reopen.
const MAX_CONSECUTIVE_FAILURES: u64 = 8;

fn ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
enum Phase {
    #[default]
    Idle,
    Building,
    Cancelling,
    Retiring,
}

/// Process-local, monotonic times in ns; absent stages serialize as null. In
/// particular we do NOT estimate component timings for legacy checkpoint().
#[derive(Default, Serialize)]
struct Trace {
    id: u64,
    capture_applied_index: u64,
    capture_sequence: Option<u64>,
    capture_start_ns: u64,
    capture_ns: Option<u64>,
    build_start_ns: Option<u64>,
    build_end_ns: Option<u64>,
    build_ns: Option<u64>,
    prepublish_applied_index: Option<u64>,
    publish_start_ns: Option<u64>,
    publish_end_ns: Option<u64>,
    publish_ns: Option<u64>,
    runtime_swap_ns: Option<u64>,
    retire_start_ns: Option<u64>,
    retire_end_ns: Option<u64>,
    retire_ns: Option<u64>,
    destruction_ns: Option<u64>,
    cleanup_ns: Option<u64>,
    retirement_bytes: u64,
    reserved_bytes: u64,
    checkpoint_sequence: Option<u64>,
    durable_sequence: Option<u64>,
    retained_suffix_bytes: Option<u64>,
    retained_suffix_frames: Option<u64>,
    reclaimed_files: Option<usize>,
    cleanup_pending: Option<bool>,
    complete_ns: Option<u64>,
    checkpoint_ns: Option<u64>,
    failure: Option<&'static str>,
}

impl Trace {
    fn published(&mut self, r: CheckpointResult) {
        self.checkpoint_sequence = Some(r.checkpoint_sequence);
        self.durable_sequence = Some(r.durable_sequence);
        self.retained_suffix_bytes = Some(r.retained_suffix_bytes);
        self.retained_suffix_frames = Some(r.retained_suffix_frames);
    }
}

enum Admission {
    Disabled,
    Blocked,
    Busy,
    Accepted(u64),
    Completed(u64),
    Failed,
}

impl Admission {
    fn response(&self) -> Value {
        match self {
            Self::Disabled => error(
                "MAINTENANCE_DISABLED",
                "Explicit engine checkpoint mode required",
            ),
            Self::Blocked => error(
                "MAINTENANCE_BLOCKED",
                "Maintenance suspended pending operator recovery",
            ),
            Self::Busy => error(
                "MAINTENANCE_BUSY",
                "Checkpoint active or retry interval pending",
            ),
            Self::Accepted(id) | Self::Completed(id) => ok(json!({
                "id":id, "accepted":true, "completed":matches!(self,Self::Completed(_))
            })),
            Self::Failed => error(
                "MAINTENANCE_FAILED",
                "Checkpoint not published; inspect maintenance_status",
            ),
        }
    }
}

struct Manual {
    reply: oneshot::Sender<Value>,
    applied: u64,
    committed: u64,
}

pub(super) struct Maintenance {
    policy: Policy,
    origin: Instant,
    worker: Option<Worker>,
    // A fatal protocol error must not drop a materialized tree on the actor.
    // The blocking shutdown owns this mailbox through the final worker join.
    stranded: Option<Completion>,
    blocked: Option<&'static str>,
    consecutive_failures: u64,
    phase: Phase,
    next_id: u64,
    current: Trace,
    last: Option<Trace>,
    retry: Option<Instant>,
    captures: u64,
    published: u64,
    selector_commits: u64,
    last_selector_commit_ns: Option<u64>,
    cancelled: u64,
    refused: u64,
    stale: u64,
    failed: u64,
    retired: u64,
    peak_retirement_bytes: u64,
    admission_refusals: u64,
    manual: Option<Manual>,
}

impl Maintenance {
    pub(super) fn open(policy: Policy, engine: &mut Engine) -> io::Result<Self> {
        let origin = Instant::now();
        let worker = if policy.mode == Mode::Background {
            Some(Worker::start(origin)?)
        } else {
            None
        };
        policy.configure(engine)?;
        let blocked = engine
            .checkpoint_status()
            .cleanup_pending
            .then_some("cleanup_pending");
        Ok(Self {
            policy,
            origin,
            worker,
            stranded: None,
            blocked,
            consecutive_failures: 0,
            phase: Phase::Idle,
            next_id: 0,
            current: Trace::default(),
            last: None,
            retry: None,
            captures: 0,
            published: 0,
            selector_commits: 0,
            last_selector_commit_ns: None,
            cancelled: 0,
            refused: 0,
            stale: 0,
            failed: 0,
            retired: 0,
            peak_retirement_bytes: 0,
            admission_refusals: 0,
            manual: None,
        })
    }

    pub(super) fn has_worker(&self) -> bool {
        self.worker.is_some()
    }

    fn backing_off(&self) -> bool {
        self.retry
            .is_some_and(|at| at.elapsed() < Duration::from_millis(self.policy.retry_ms))
    }

    fn busy(&self) -> bool {
        self.blocked.is_some() || self.phase != Phase::Idle || self.backing_off()
    }

    pub(super) fn reject_new_proposal(&mut self, engine: &Engine) -> bool {
        if self.policy.debt_limit > 0
            && engine.checkpoint_status().wal_bytes >= self.policy.debt_limit
        {
            self.admission_refusals += 1;
            return true;
        }
        false
    }

    pub(super) fn cancel(&mut self, engine: &mut Engine) -> io::Result<()> {
        if self.phase == Phase::Building {
            engine.abort_checkpoint_generation()?;
            self.phase = Phase::Cancelling;
        }
        Ok(())
    }

    fn cancel_if_due(&mut self, engine: &mut Engine) -> io::Result<()> {
        if self.phase != Phase::Building {
            return Ok(());
        }
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        if test_marker("cancel")? {
            return self.cancel(engine);
        }
        if self.policy.cancel_ms > 0
            && ns(self.origin).saturating_sub(self.current.capture_start_ns)
                >= self.policy.cancel_ms.saturating_mul(1_000_000)
        {
            self.cancel(engine)?;
        }
        Ok(())
    }

    /// The caller invokes this only after actor serving has stopped and the
    /// Engine has been dropped, even on a poisoned Store.
    pub(super) fn stop(&mut self) -> io::Result<()> {
        match &mut self.worker {
            Some(worker) => worker.stop(),
            None => Ok(()),
        }
    }

    pub(super) async fn next(&mut self) -> io::Result<Completion> {
        match &mut self.worker {
            Some(worker) => worker
                .replies
                .recv()
                .await
                .ok_or_else(|| io::Error::other("checkpoint worker exited unexpectedly")),
            None => std::future::pending().await,
        }
    }

    fn check_store(&mut self, engine: &Engine) -> io::Result<titan::storage::CheckpointStatus> {
        let status = engine.checkpoint_status();
        if status.poisoned {
            return Err(io::Error::other("poisoned Engine Store requires recovery"));
        }
        if status.cleanup_pending {
            self.blocked = Some("cleanup_pending");
        }
        Ok(status)
    }

    /// The ordinary legacy-format path is unchanged. For an existing
    /// generation Store the default inline schedule must use the same
    /// failure/cleanup state machine as either explicit generation mode.
    pub(super) fn tick(&mut self, engine: &mut Engine) -> io::Result<bool> {
        self.cancel_if_due(engine)?;
        let status = self.check_store(engine)?;
        if self.policy.mode == Mode::Legacy && !status.generations_enabled {
            return engine.checkpoint_if_needed(self.policy.threshold);
        }
        if self.busy() {
            return Ok(false);
        }
        let due = status.wal_bytes > 0
            && self.policy.threshold > 0
            && status.wal_bytes >= self.policy.threshold;
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        let due = test_marker("trigger")? || due;
        if due {
            return Ok(matches!(self.request(engine)?, Admission::Completed(_)));
        }
        Ok(false)
    }

    fn preflight(&mut self, engine: &Engine) -> io::Result<Option<Admission>> {
        let status = self.check_store(engine)?;
        if self.blocked.is_some() {
            return Ok(Some(Admission::Blocked));
        }
        if self.busy() {
            return Ok(Some(Admission::Busy));
        }
        // The default generation wrapper historically does nothing at zero
        // WAL debt; no materialized work means no retirement reservation.
        if status.generations_enabled && (self.policy.mode != Mode::Legacy || status.wal_bytes != 0)
        {
            let charge = status.reservation_bytes(&self.policy.budget);
            if charge > self.policy.retirement_limit || charge == u64::MAX {
                return Ok(Some(Admission::Failed));
            }
        }
        Ok(None)
    }

    fn request(&mut self, engine: &mut Engine) -> io::Result<Admission> {
        let refused = self.preflight(engine)?;
        if let Some(admission @ (Admission::Blocked | Admission::Busy)) = refused {
            return Ok(admission);
        }
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("maintenance attempt IDs exhausted"))?;
        let id = self.next_id;
        self.current = Trace {
            id,
            capture_start_ns: ns(self.origin),
            capture_applied_index: engine.applied_index(),
            ..Trace::default()
        };
        self.retry = None;
        if self.policy.mode == Mode::LegacySync {
            // Legacy errors deliberately retain the preexisting fail-stop contract.
            engine.checkpoint()?;
            let s = engine.checkpoint_status();
            self.current.checkpoint_sequence = Some(s.checkpoint_sequence);
            self.current.durable_sequence = Some(s.sequence);
            self.finish(engine);
            return Ok(Admission::Completed(id));
        }
        if refused.is_some() {
            self.reject(Failure::Budget);
            self.finish(engine);
            return Ok(Admission::Failed);
        }
        self.current.reserved_bytes = engine
            .checkpoint_status()
            .reservation_bytes(&self.policy.budget);
        let result = engine.begin_checkpoint_generation(self.policy.budget);
        self.current.capture_ns = Some(ns(self.origin) - self.current.capture_start_ns);
        let input = match result {
            Ok(capture) => capture,
            Err(error) => {
                self.reject(Self::classify(engine, error)?);
                self.finish(engine);
                return Ok(Admission::Failed);
            }
        };
        self.captures += 1;
        self.phase = Phase::Building;
        self.current.capture_sequence = Some(input.sequence());
        let build = Job::Build(input);
        if let Some(worker) = &mut self.worker {
            worker.submit(id, build)?;
            Ok(Admission::Accepted(id))
        } else {
            self.complete(engine, build.execute(id, self.origin, None))?;
            Ok(if self.succeeded() {
                Admission::Completed(id)
            } else {
                Admission::Failed
            })
        }
    }

    fn classify(engine: &Engine, error: io::Error) -> io::Result<Failure> {
        let class = Failure::classify(&error, engine.checkpoint_status().poisoned);
        if class.is_fatal() {
            Err(error)
        } else {
            Ok(class)
        }
    }

    fn reject(&mut self, failure: Failure) {
        self.current.failure = Some(match failure {
            Failure::Budget => "resource_refusal",
            Failure::Busy => "worker_busy",
            Failure::Stale => "stale",
            Failure::Cancelled => "cancelled",
            Failure::Io => "maintenance_io",
            Failure::Cleanup => {
                self.current.cleanup_pending = Some(true);
                "cleanup_pending"
            }
            Failure::Invariant | Failure::Ambiguous => unreachable!("fatal error passed to retry"),
        });
    }

    fn succeeded(&self) -> bool {
        self.last.as_ref().is_some_and(|r| r.failure.is_none())
    }

    fn finish(&mut self, engine: &mut Engine) {
        let end = ns(self.origin);
        self.current.complete_ns = Some(end);
        self.current.checkpoint_ns = Some(end - self.current.capture_start_ns);
        if self.current.failure.is_some() {
            self.retry = Some(Instant::now());
            self.consecutive_failures += 1;
            if self.consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                self.blocked = Some("repeated_failure");
            }
        } else {
            self.consecutive_failures = 0;
        }
        if self.current.cleanup_pending == Some(true) {
            engine.note_checkpoint_cleanup_pending();
            self.blocked = Some("cleanup_pending");
        }
        match self.current.failure {
            None => self.published += 1,
            Some("resource_refusal" | "worker_busy") => self.refused += 1,
            Some("stale") => self.stale += 1,
            Some("cancelled") => self.cancelled += 1,
            Some(_) => self.failed += 1,
        }
        self.last = Some(std::mem::take(&mut self.current));
        self.phase = Phase::Idle;
    }

    fn complete(&mut self, engine: &mut Engine, msg: Completion) -> io::Result<()> {
        // Only one build ever exists; do not publish from a foreign epoch,
        // unexpected reply kind, or already-cancelled capture.
        let valid_phase = matches!(
            (&msg.output, self.phase),
            (Output::Retired(_), Phase::Retiring)
                | (Output::Built(_), Phase::Building | Phase::Cancelling)
        );
        if self.current.id != msg.id || !valid_phase {
            self.stranded = Some(msg);
            return Err(io::Error::other(
                "checkpoint completion identifier/phase mismatch",
            ));
        }
        if let Err(e) = self.cancel_if_due(engine) {
            self.stranded = Some(msg);
            return Err(e);
        }
        match msg.output {
            Output::Retired(report) => {
                self.current.destruction_ns = Some(report.destruction_ns);
                self.current.cleanup_ns = Some(report.cleanup_ns);
                self.current.retire_start_ns = Some(msg.start);
                self.current.retire_end_ns = Some(msg.end);
                self.current.retire_ns = Some(msg.end - msg.start);
                self.current.reclaimed_files = Some(report.reclaimed_files);
                self.current.cleanup_pending =
                    Some(self.current.cleanup_pending.unwrap_or(false) || report.cleanup_pending);
                self.retired += 1;
                self.finish(engine);
                Ok(())
            }
            Output::Built(result) => {
                self.current.build_start_ns = Some(msg.start);
                self.current.build_end_ns = Some(msg.end);
                self.current.build_ns = Some(msg.end - msg.start);
                let prepared = match result {
                    Ok(p) => *p,
                    Err(error) => {
                        let failure = Self::classify(engine, error)?;
                        engine.abort_checkpoint_generation()?;
                        self.reject(
                            if self.phase == Phase::Cancelling && failure != Failure::Cleanup {
                                Failure::Cancelled
                            } else {
                                failure
                            },
                        );
                        self.finish(engine);
                        return Ok(());
                    }
                };
                let reserve = engine
                    .checkpoint_status()
                    .reservation_bytes(&self.policy.budget);
                let (outcome, retirement) = if self.phase == Phase::Cancelling {
                    (Ok(Err(Failure::Cancelled)), prepared.into_retirement())
                } else if reserve > self.policy.retirement_limit || reserve == u64::MAX {
                    (Ok(Err(Failure::Budget)), prepared.into_retirement())
                } else {
                    self.current.reserved_bytes = reserve;
                    self.current.prepublish_applied_index = Some(engine.applied_index());
                    let start = ns(self.origin);
                    self.current.publish_start_ns = Some(start);
                    let (result, retirement) = engine.publish_checkpoint_deferred(prepared);
                    let end = ns(self.origin);
                    self.current.publish_end_ns = Some(end);
                    self.current.publish_ns = Some(end - start);
                    let outcome = match result {
                        Ok(r) => {
                            self.selector_commits += 1;
                            self.last_selector_commit_ns = Some(end);
                            self.current.runtime_swap_ns = Some(retirement.runtime_swap_ns());
                            Ok(Ok(r))
                        }
                        Err(e) => Self::classify(engine, e).map(Err),
                    };
                    (outcome, retirement)
                };
                let bytes = retirement.bytes();
                self.current.retirement_bytes = bytes;
                self.peak_retirement_bytes = self.peak_retirement_bytes.max(bytes);
                self.phase = Phase::Retiring;
                // Always transfer ownership *before* propagating a fatal
                // publication error: uncertain selection is not a retry.
                let job = Job::Retire(retirement);
                let inline = if let Some(worker) = &mut self.worker {
                    worker.submit(msg.id, job)?;
                    None
                } else {
                    Some(job.execute(msg.id, self.origin, None))
                };
                if bytes > self.current.reserved_bytes {
                    return Err(io::Error::other(
                        "retirement charge exceeds admission reservation",
                    ));
                }
                match outcome? {
                    Ok(r) => self.current.published(r),
                    Err(failure) => {
                        engine.abort_checkpoint_generation()?;
                        self.reject(failure);
                    }
                }
                if let Some(msg) = inline {
                    self.complete(engine, msg)?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(feature = "velocity-checkpoint-test-hooks")]
fn test_marker(name: &str) -> io::Result<bool> {
    let Some(dir) = std::env::var_os("TITAN_CHECKPOINT_TEST_DIR").filter(|dir| !dir.is_empty())
    else {
        return Ok(false);
    };
    match std::fs::remove_file(std::path::PathBuf::from(dir).join(name)) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

impl Node {
    pub(super) fn maintenance_status(&self) -> Value {
        let m = &self.maintenance;
        let s = self.engine.checkpoint_status();
        let blocked = if s.cleanup_pending {
            Some("cleanup_pending")
        } else {
            m.blocked
        };
        let phase = match m.phase {
            Phase::Idle if blocked.is_some() => "blocked",
            Phase::Idle if m.backing_off() => "retry",
            Phase::Idle => "idle",
            Phase::Building => "building",
            Phase::Cancelling => "cancelling",
            Phase::Retiring => "retiring",
        };
        let b = &m.policy.budget;
        let mut status = json!({
            "mode":m.policy.mode, "state":phase, "generations_enabled":s.generations_enabled,
            "worker_count":usize::from(m.worker.is_some()), "captures":m.captures, "published":m.published,
            "failed":m.failed,"refused":m.refused,"cancelled":m.cancelled,"stale":m.stale,
            "admission_refusals":m.admission_refusals,"retired":m.retired,
            "retirement_count":usize::from(m.phase==Phase::Retiring),
            "retirement_bytes":m.current.retirement_bytes,"peak_retirement_bytes":m.peak_retirement_bytes,
            "reserved_bytes":m.current.reserved_bytes, "debt_bytes":s.wal_bytes,
            "sequence":s.sequence,"checkpoint_sequence":s.checkpoint_sequence,"poisoned":s.poisoned,
            "capture_sequence":m.current.capture_sequence,"active_id":(m.phase!=Phase::Idle).then_some(m.current.id),
            "last":m.last, "now_ns":ns(m.origin), "role":role(self.raft.role),
            "leader_id":self.raft.leader_id,"term":self.raft.stable.current_term,
            "applied_index":self.engine.applied_index(),"commit_index":self.raft.stable.commit_index,
        });
        status["selector_commits"] = json!(m.selector_commits);
        status["last_selector_commit_ns"] = json!(m.last_selector_commit_ns);
        status["blocked_reason"] = json!(blocked);
        status["cleanup_pending"] = json!(s.cleanup_pending);
        status["execution"] = json!(match (s.generations_enabled, m.worker.is_some()) {
            (false, _) => "inline-legacy",
            (true, false) => "inline-generation",
            (true, true) => "background-generation",
        });
        status["consecutive_failures"] = json!(m.consecutive_failures);
        status["limits"] = json!({
            "max_consecutive_failures":MAX_CONSECUTIVE_FAILURES,
            "threshold_bytes":m.policy.threshold,"max_debt_bytes":m.policy.debt_limit,
            "retire_bytes":m.policy.retirement_limit,"retry_ms":m.policy.retry_ms,
            "cancel_ms":m.policy.cancel_ms, "retire_limit":usize::from(m.worker.is_some()),
            "max_prefix_bytes":b.max_prefix_bytes,"max_frames":b.max_frames,
            "max_frame_bytes":b.max_frame_bytes,"max_changed_keys":b.max_changed_keys,
            "max_changed_bytes":b.max_changed_bytes,"max_index_bytes":b.max_index_bytes,
            "max_value_bytes":b.max_value_bytes,"max_staging_bytes":b.max_staging_bytes,
            "max_suffix_bytes":b.max_suffix_bytes,"max_suffix_frames":b.max_suffix_frames,
            "max_suffix_effects":b.max_suffix_effects,
        });
        status
    }

    pub(super) fn engine_checkpoint(&mut self) -> io::Result<Value> {
        if self.maintenance.policy.mode == Mode::Legacy {
            return Ok(Admission::Disabled.response());
        }
        Ok(self.maintenance.request(&mut self.engine)?.response())
    }

    pub(super) fn manual_checkpoint(&mut self, reply: oneshot::Sender<Value>) -> io::Result<()> {
        // A known resource refusal cannot have a Raft side effect. Capture
        // or publication can still fail after a successful Raft compaction.
        if let Some(refusal) = self.maintenance.preflight(&self.engine)? {
            let result = if matches!(refusal, Admission::Failed) {
                // Register the same refusal and retry policy as auto scheduling.
                self.maintenance.request(&mut self.engine)?
            } else {
                refusal
            };
            let _ = reply.send(result.response());
            return Ok(());
        }
        if !self.compact_applied()? {
            let _ = reply.send(error(
                "SNAPSHOT_TOO_LARGE",
                "Raft snapshot deferred: current logical state exceeds the snapshot bound",
            ));
            return Ok(());
        }
        let request = Manual {
            reply,
            applied: self.engine.applied_index(),
            committed: self.raft.stable.commit_index,
        };
        if self.maintenance.policy.mode == Mode::Legacy {
            let status = self.engine.checkpoint_status();
            if !status.generations_enabled || status.wal_bytes == 0 {
                self.engine.checkpoint()?;
                return self.finish_manual(request);
            }
        }
        match self.maintenance.request(&mut self.engine)? {
            Admission::Accepted(_) => self.maintenance.manual = Some(request),
            Admission::Completed(_) => return self.finish_manual(request),
            failure => {
                let _ = request.reply.send(failure.response());
            }
        }
        Ok(())
    }

    fn finish_manual(&mut self, manual: Manual) -> io::Result<()> {
        // Historical ACK: the actor may have applied additional suffix entries
        // since this request arrived. Never acknowledge only queue acceptance.
        self.journal.store.checkpoint()?;
        self.event(
            "checkpoint",
            "State machine and Raft store checkpointed".into(),
        );
        let mut result = json!({"id":self.raft.id,"applied_index":manual.applied,"commit_index":manual.committed});
        if self.engine.checkpoint_status().cleanup_pending {
            result["cleanup_pending"] = json!(true);
        }
        let _ = manual.reply.send(ok(result));
        Ok(())
    }

    pub(super) fn finish_maintenance(&mut self, msg: Completion) -> io::Result<()> {
        self.maintenance.complete(&mut self.engine, msg)?;
        if self.maintenance.phase == Phase::Idle {
            if let Some(request) = self.maintenance.manual.take() {
                if self.maintenance.succeeded() {
                    self.finish_manual(request)?;
                } else {
                    let _ = request.reply.send(Admission::Failed.response());
                }
            } else if self.maintenance.succeeded() {
                self.event(
                    "checkpoint",
                    "Engine generation published and retirement completed".into(),
                );
            } else {
                self.event(
                    "checkpoint-deferred",
                    "Inspect maintenance_status for retry or recovery requirements".into(),
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
