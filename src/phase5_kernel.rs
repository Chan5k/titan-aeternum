//! Opt-in, single-thread cooperative scheduler for small, trusted, stepped jobs.
//! The caller owns identity verification, transaction semantics and the dispatch loop.
//! The only automatically charged unit is one callback invocation. Reservations cover
//! scheduler-provided scratch, not the process heap. Logical I/O must be precharged.
//! No preemption, rollback, timer thread, work stealing or process-wide quotas.

use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

/// Outstanding reservations. A job retains its entire scratch allocation until
/// terminal dispatch. Work and logical I/O are returned as they are consumed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Resources {
    pub jobs: usize,
    pub scratch_bytes: usize,
    pub work: u64,
    pub logical_io_bytes: u64,
}

impl Resources {
    fn fits(self, limit: Resources) -> bool {
        self.jobs <= limit.jobs
            && self.scratch_bytes <= limit.scratch_bytes
            && self.work <= limit.work
            && self.logical_io_bytes <= limit.logical_io_bytes
    }

    fn plus(self, other: Self) -> Option<Self> {
        Some(Self {
            jobs: self.jobs.checked_add(other.jobs)?,
            scratch_bytes: self.scratch_bytes.checked_add(other.scratch_bytes)?,
            work: self.work.checked_add(other.work)?,
            logical_io_bytes: self.logical_io_bytes.checked_add(other.logical_io_bytes)?,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub global: Resources,
    pub per_principal: Resources,
    /// Shared ceiling for noninteractive work; protects headroom for point reads.
    pub bulk: Resources,
    /// At most this many callbacks per turn, even for urgent jobs.
    pub quantum: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            global: Resources {
                jobs: 64,
                scratch_bytes: 8 << 20,
                work: 1_000_000,
                logical_io_bytes: 1 << 30,
            },
            per_principal: Resources {
                jobs: 8,
                scratch_bytes: 2 << 20,
                work: 250_000,
                logical_io_bytes: 1 << 28,
            },
            bulk: Resources {
                jobs: 48,
                scratch_bytes: 6 << 20,
                work: 750_000,
                logical_io_bytes: 768 << 20,
            },
            quantum: 8,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    Interactive,
    Analytical,
    Background,
}

#[derive(Clone, Debug)]
pub struct Context {
    pub principal: String,
    pub transaction_id: Option<u64>,
    pub trace_id: u64,
    pub priority: Priority,
    pub work: u64,
    pub scratch_bytes: usize,
    pub logical_io_bytes: u64,
    /// Starts at admission; queue time is not free.
    pub timeout: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    More,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Yielded,
    Complete,
    Cancelled,
    Expired,
    WorkLimit,
    IoLimit,
    Failed,
    Panicked,
}

#[derive(Debug, Serialize)]
pub struct Turn {
    pub job_id: u64,
    pub principal: String,
    pub trace_id: u64,
    pub transaction_id: Option<u64>,
    pub priority: Priority,
    pub granted: u32,
    pub work: u32,
    pub logical_io_bytes: u64,
    pub status: Status,
    /// Callback wall time plus dispatch checks; not CPU time.
    pub wall_ns: u64,
    /// This caller error is omitted from serialization. Do not log Debug to clients.
    #[serde(skip)]
    pub error: Option<String>,
}

/// Capability rather than a predictable job number for cancellation. Cancellation
/// is observed before and after each callback, not asynchronously inside it.
#[derive(Debug, Clone)]
pub struct Ticket {
    id: u64,
    deadline: Instant,
    cancel: Arc<AtomicBool>,
}

impl Ticket {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
    }
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    pub fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Acquire)
    }
    fn stop_reason(&self) -> Option<Status> {
        if self.cancelled() {
            Some(Status::Cancelled)
        } else if Instant::now() >= self.deadline {
            Some(Status::Expired)
        } else {
            None
        }
    }
}

pub struct Step<'a> {
    pub context: &'a Context,
    pub ticket: &'a Ticket,
    pub scratch: &'a mut [u8],
    io_left: &'a mut u64,
    refused: bool,
}

impl Step<'_> {
    /// Call BEFORE doing I/O. A denied charge ends the job even if the caller
    /// ignores the result. Physical I/O and allocations outside scratch are not metered.
    pub fn charge_io(&mut self, bytes: u64) -> Result<(), String> {
        if !self.refused {
            if let Some(rest) = self.io_left.checked_sub(bytes) {
                *self.io_left = rest;
                return Ok(());
            }
        }
        self.refused = true;
        Err("logical I/O budget exhausted".into())
    }
}

type Callback<'a> = dyn FnMut(&mut Step<'_>) -> Result<Progress, String> + 'a;

struct Job<'a> {
    context: Context,
    ticket: Ticket,
    work_left: u64,
    io_left: u64,
    scratch: Vec<u8>,
    callback: Box<Callback<'a>>,
}

impl Job<'_> {
    fn outstanding(&self) -> Resources {
        Resources {
            jobs: 1,
            scratch_bytes: self.scratch.len(),
            work: self.work_left,
            logical_io_bytes: self.io_left,
        }
    }

    fn execute(&mut self, quantum: u32) -> Turn {
        let start = Instant::now();
        let ordinary = match self.context.priority {
            Priority::Interactive => quantum,
            Priority::Analytical => quantum.div_ceil(2),
            Priority::Background => quantum.div_ceil(4),
        };
        // Give a job close to its deadline the rest of its *own* bounded turn.
        // Never skip another queued principal or a sibling job.
        let slice =
            if self.ticket.deadline.saturating_duration_since(start) <= Duration::from_millis(5) {
                quantum
            } else {
                ordinary
            };
        let granted = self.work_left.min(u64::from(slice)) as u32;
        let before = self.io_left;
        let mut work = 0;
        let mut error = None;
        let status = loop {
            if let Some(s) = self.ticket.stop_reason() {
                break s;
            }
            if self.work_left == 0 {
                break Status::WorkLimit;
            }
            if work == granted {
                break Status::Yielded;
            }
            self.work_left -= 1;
            work += 1;
            let mut step = Step {
                context: &self.context,
                ticket: &self.ticket,
                scratch: &mut self.scratch,
                io_left: &mut self.io_left,
                refused: false,
            };
            let Ok(result) = catch_unwind(AssertUnwindSafe(|| (self.callback)(&mut step))) else {
                break Status::Panicked;
            };
            if step.refused {
                break Status::IoLimit;
            }
            match result {
                Ok(progress) => {
                    if let Some(s) = self.ticket.stop_reason() {
                        break s;
                    }
                    if progress == Progress::Done {
                        break Status::Complete;
                    }
                }
                Err(message) => {
                    error = Some(message);
                    break Status::Failed;
                }
            }
        };
        Turn {
            job_id: self.ticket.id,
            principal: self.context.principal.clone(),
            trace_id: self.context.trace_id,
            transaction_id: self.context.transaction_id,
            priority: self.context.priority,
            granted,
            work,
            status,
            logical_io_bytes: before - self.io_left,
            wall_ns: start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            error,
        }
    }
}

struct Queue<'a> {
    principal: String,
    jobs: VecDeque<Job<'a>>,
}

/// Single-owner dispatch; nested round robin over principals, then their jobs.
/// No history retained. Admission computes pressure from the bounded live queues
/// (no separate counters that can drift on an early return).
pub struct Kernel<'a> {
    limits: Limits,
    next_id: u64,
    queues: VecDeque<Queue<'a>>,
}

impl<'a> Kernel<'a> {
    pub fn new(limits: Limits) -> Result<Self, String> {
        if !(1..=4096).contains(&limits.quantum)
            || !(1..=4096).contains(&limits.global.jobs)
            || limits.global.scratch_bytes > 64 << 20
            || limits.per_principal.jobs == 0
            || limits.global.work == 0
            || limits.per_principal.work == 0
        {
            return Err("invalid kernel ceiling".into());
        }
        Ok(Self {
            limits,
            next_id: 1,
            queues: VecDeque::new(),
        })
    }

    fn count(&self, include: impl Fn(&Job<'a>) -> bool) -> Resources {
        self.queues
            .iter()
            .flat_map(|queue| &queue.jobs)
            .filter(|job| include(job))
            .fold(Resources::default(), |usage, j| {
                usage.plus(j.outstanding()).expect("admitted bounds")
            })
    }
    pub fn pressure(&self) -> Resources {
        self.count(|_| true)
    }
    pub fn principal_pressure(&self, principal: &str) -> Resources {
        self.count(|j| j.context.principal == principal)
    }

    pub fn submit<F>(&mut self, context: Context, callback: F) -> Result<Ticket, String>
    where
        F: FnMut(&mut Step<'_>) -> Result<Progress, String> + 'a,
    {
        if context.principal.is_empty()
            || context.principal.len() > 64
            || !context
                .principal
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            || context.timeout.is_zero()
            || context.work == 0
        {
            return Err("invalid job context".into());
        }
        let deadline = Instant::now()
            .checked_add(context.timeout)
            .ok_or("deadline overflow")?;
        let request = Resources {
            jobs: 1,
            scratch_bytes: context.scratch_bytes,
            work: context.work,
            logical_io_bytes: context.logical_io_bytes,
        };
        let fits =
            |used: Resources, cap: Resources| used.plus(request).is_some_and(|sum| sum.fits(cap));
        if !fits(
            self.principal_pressure(&context.principal),
            self.limits.per_principal,
        ) {
            return Err("principal quota".into());
        }
        if context.priority != Priority::Interactive
            && !fits(
                self.count(|j| j.context.priority != Priority::Interactive),
                self.limits.bulk,
            )
        {
            return Err("bulk ceiling".into());
        }
        if !fits(self.pressure(), self.limits.global) {
            return Err("global quota".into());
        }
        let mut scratch = Vec::new();
        scratch
            .try_reserve_exact(context.scratch_bytes)
            .map_err(|_| "scratch allocation failed")?;
        scratch.resize(context.scratch_bytes, 0);
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or("job identifier exhausted")?;
        let ticket = Ticket {
            id,
            deadline,
            cancel: Arc::new(AtomicBool::new(false)),
        };
        let queue = if let Some(q) = self
            .queues
            .iter_mut()
            .find(|q| q.principal == context.principal)
        {
            q
        } else {
            self.queues.push_back(Queue {
                principal: context.principal.clone(),
                jobs: VecDeque::new(),
            });
            self.queues.back_mut().expect("queue just added")
        };
        queue.jobs.push_back(Job {
            work_left: context.work,
            io_left: context.logical_io_bytes,
            context,
            ticket: ticket.clone(),
            scratch,
            callback: Box::new(callback),
        });
        Ok(ticket)
    }

    /// Executes at most one principal turn. Terminal dispatch drops the job,
    /// including scratch, on **all** exit paths. Idle returns None.
    pub fn dispatch(&mut self) -> Option<Turn> {
        let mut queue = self.queues.pop_front()?;
        let mut job = queue.jobs.pop_front().expect("queues are nonempty");
        let turn = job.execute(self.limits.quantum);
        if turn.status == Status::Yielded {
            queue.jobs.push_back(job);
        }
        if !queue.jobs.is_empty() {
            self.queues.push_back(queue);
        }
        Some(turn)
    }
}

#[derive(Debug, Serialize)]
pub struct DemoReport {
    pub scope: &'static str,
    pub foreground_reads: u32,
    pub foreground_sum: i64,
    pub completed_jobs: u32,
    pub cancelled_jobs: u32,
    pub expired_jobs: u32,
    pub total_work: u64,
    pub logical_io_bytes: u64,
    pub peak_reserved_bytes: usize,
    pub remaining_reserved_bytes: usize,
    /// Maximum number of intervening dispatches between consecutive turns of the same job.
    pub max_turn_gap: usize,
    pub results_match: bool,
    pub trace: Vec<Turn>,
}

fn demo_context(
    principal: &str,
    trace_id: u64,
    priority: Priority,
    work: u64,
    scratch_bytes: usize,
) -> Context {
    Context {
        principal: principal.into(),
        transaction_id: None,
        trace_id,
        priority,
        work,
        scratch_bytes,
        logical_io_bytes: work * 8,
        timeout: Duration::from_secs(30),
    }
}

// Persist a checked accumulator in reserved scratch across quanta.
fn add_value(step: &mut Step<'_>, value: i64) -> Result<i64, String> {
    let bytes: &mut [u8; 8] = (&mut *step.scratch)
        .try_into()
        .map_err(|_| "invalid accumulator")?;
    let sum = i64::from_le_bytes(*bytes)
        .checked_add(value)
        .ok_or("sum overflow")?;
    *bytes = sum.to_le_bytes();
    Ok(sum)
}

/// Runs caller-supplied, bounded read-only lookups while a ledger scan and a
/// streaming checksum share the dispatcher. Results are never fabricated:
/// verify foreground_sum against the caller's own source of truth.
pub fn run_with_reads<F>(reads: u32, mut read: F) -> Result<DemoReport, String>
where
    F: FnMut(u32) -> Result<i64, String>,
{
    if !(1..=256).contains(&reads) {
        return Err("read count must be 1..=256".into());
    }
    let ledger: Vec<i64> = (0..128).map(|i| (i * 37) % 109 - 45).collect();
    let mut checksum = crc32fast::Hasher::new();
    let mut sum = 0_i64;
    let mut scanned = 0;
    let mut packed = 0;
    let mut foreground_sum = 0_i64;
    let mut foreground_reads = 0;
    let mut trace = Vec::new();
    let mut peak_reserved_bytes = 0;
    let remaining_reserved_bytes;
    {
        let mut kernel = Kernel::new(Limits::default())?;
        kernel.submit(
            demo_context("analyst", 1, Priority::Analytical, ledger.len() as u64, 8),
            |s| {
                s.charge_io(8)?;
                sum = add_value(s, ledger[scanned])?;
                scanned += 1;
                Ok(if scanned == ledger.len() {
                    Progress::Done
                } else {
                    Progress::More
                })
            },
        )?;
        kernel.submit(
            demo_context(
                "maintenance",
                2,
                Priority::Background,
                ledger.len() as u64,
                23 * 8,
            ),
            |s| {
                s.charge_io(8)?;
                let start = (packed * 8) % s.scratch.len();
                s.scratch[start..start + 8].copy_from_slice(&ledger[packed].to_le_bytes());
                packed += 1;
                if start + 8 == s.scratch.len() || packed == ledger.len() {
                    checksum.update(&s.scratch[..start + 8]);
                }
                Ok(if packed == ledger.len() {
                    Progress::Done
                } else {
                    Progress::More
                })
            },
        )?;
        kernel.submit(
            demo_context("interactive", 3, Priority::Interactive, reads.into(), 8),
            |s| {
                s.charge_io(8)?;
                let value = read(foreground_reads)?;
                foreground_sum = add_value(s, value)?;
                foreground_reads += 1;
                Ok(if foreground_reads == reads {
                    Progress::Done
                } else {
                    Progress::More
                })
            },
        )?;
        let cancelled = kernel.submit(
            demo_context("maintenance", 4, Priority::Background, 1, 16),
            |_| Err("cancelled job ran".into()),
        )?;
        cancelled.cancel();
        let expire = Context {
            timeout: Duration::from_millis(1),
            ..demo_context("analyst", 5, Priority::Analytical, 1, 16)
        };
        let deadline = kernel
            .submit(expire, |_| Err("expired job ran".into()))?
            .deadline();
        // Force a real queue deadline, not a simulated clock or scripted outcome.
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        while kernel.pressure().jobs > 0 {
            peak_reserved_bytes = peak_reserved_bytes.max(kernel.pressure().scratch_bytes);
            let mut turn = kernel.dispatch().ok_or("missing runnable job")?;
            if !matches!(
                turn.status,
                Status::Complete | Status::Yielded | Status::Cancelled | Status::Expired
            ) {
                return Err(turn
                    .error
                    .take()
                    .unwrap_or_else(|| format!("kernel job {}: {:?}", turn.job_id, turn.status)));
            }
            trace.push(turn);
        }
        remaining_reserved_bytes = kernel.pressure().scratch_bytes;
    }
    let count = |status| trace.iter().filter(|turn| turn.status == status).count() as u32;
    let mut last = BTreeMap::new();
    let mut max_turn_gap = 0;
    for (n, turn) in trace.iter().enumerate() {
        if let Some(previous) = last.insert(turn.job_id, n) {
            max_turn_gap = max_turn_gap.max(n - previous - 1);
        }
    }
    let completed_jobs = count(Status::Complete);
    let expired_jobs = count(Status::Expired);
    let cancelled_jobs = count(Status::Cancelled);
    let total_work = trace.iter().map(|t| u64::from(t.work)).sum();
    let logical_io_bytes = trace.iter().map(|t| t.logical_io_bytes).sum();
    let reference_bytes: Vec<_> = ledger.iter().flat_map(|x| x.to_le_bytes()).collect();
    let results_match = completed_jobs == 3
        && expired_jobs == 1
        && cancelled_jobs == 1
        && packed == ledger.len()
        && scanned == ledger.len()
        && foreground_reads == reads
        && sum == ledger.iter().sum::<i64>()
        && checksum.finalize() == crc32fast::hash(&reference_bytes)
        && remaining_reserved_bytes == 0
        && total_work == ledger.len() as u64 * 2 + u64::from(reads)
        && logical_io_bytes == total_work * 8
        && max_turn_gap <= 5;
    let scope = concat!(
        "Local cooperative callbacks; scratch reservations, 8-byte logical values, wall time not CPU. ",
        "Scan/checksum and accounting checked; caller validates foreground values."
    );
    Ok(DemoReport {
        scope,
        foreground_reads,
        foreground_sum,
        completed_jobs,
        cancelled_jobs,
        expired_jobs,
        total_work,
        logical_io_bytes,
        peak_reserved_bytes,
        remaining_reserved_bytes,
        max_turn_gap,
        results_match,
        trace,
    })
}

/// Standalone reference run. No DB or network required.
pub fn run_demo() -> Result<DemoReport, String> {
    let accounts: BTreeMap<u32, i64> = (0..64).map(|i| (i, i64::from(i) * 9 - 10)).collect();
    let mut report = run_with_reads(64, |i| {
        accounts
            .get(&i)
            .copied()
            .ok_or_else(|| "missing account".into())
    })?;
    report.results_match &= report.foreground_sum == accounts.values().sum::<i64>();
    report.scope = concat!(
        "Local BTreeMap reads, ledger scan, checksum, cancellation and queue expiry. ",
        "Cooperative work units, scratch and logical I/O only; wall time not CPU."
    );
    Ok(report)
}
