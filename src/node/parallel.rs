//! Transport authenticates. The actor owns quorum, captured frontier, admission,
//! cancellation, metrics and replies. CPU workers can do none of those:
//! their only capability is a sealed, bounded SQL input and a ticket.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc as sync, Mutex};
use std::thread;
use titan::sql::IndexedView;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Ticket {
    id: u64,
    term: u64,
    index: u64,
    head: u64,
}

struct Job {
    ticket: Ticket,
    view: IndexedView,
    cancel: Arc<AtomicBool>,
    deadline: Instant,
    sent: Instant,
}

struct Waiter {
    ticket: Ticket,
    reply: Option<oneshot::Sender<Value>>,
    cancel: Arc<AtomicBool>,
    received: Instant,
    charge: usize,
}

enum Outcome {
    Finished(Result<Value, String>),
    Failed,
    Cancelled,
}

pub(super) struct Done {
    ticket: Ticket,
    outcome: Outcome,
    queued: Duration,
    elapsed: Duration,
}

#[derive(Default)]
struct Activity {
    active: AtomicUsize,
    peak: AtomicUsize,
    // These controls exist only in the unit-test binary and are local
    // to one test's pool, never environmental or remote controls.
    #[cfg(test)]
    hold: AtomicBool,
    #[cfg(test)]
    inside: AtomicUsize,
    #[cfg(test)]
    panic_next: AtomicBool,
}

fn work(job: Job, activity: &Activity) -> Done {
    let Job {
        ticket,
        view,
        cancel,
        deadline,
        sent,
    } = job;
    let active = activity.active.fetch_add(1, Ordering::Relaxed) + 1;
    activity.peak.fetch_max(active, Ordering::Relaxed);
    let start = Instant::now();
    let stopped = || cancel.load(Ordering::Acquire) || Instant::now() >= deadline;
    let result = std::panic::catch_unwind(|| {
        #[cfg(test)]
        let at = std::cell::Cell::new(0);
        view.execute(&|| {
            #[cfg(test)]
            {
                at.set(at.get() + 1);
                if at.get() == 2 {
                    // In the executor, on the first input row.
                    assert!(
                        !activity.panic_next.swap(false, Ordering::SeqCst),
                        "worker test panic"
                    );
                    activity.inside.fetch_add(1, Ordering::SeqCst);
                    while activity.hold.load(Ordering::SeqCst) && !stopped() {
                        thread::sleep(Duration::from_millis(1));
                    }
                    activity.inside.fetch_sub(1, Ordering::SeqCst);
                }
            }
            stopped()
        })
    });
    let outcome = match result {
        Err(_) => Outcome::Failed,
        Ok(_) if stopped() => Outcome::Cancelled,
        Ok(r) => Outcome::Finished(r),
    };
    activity.active.fetch_sub(1, Ordering::Relaxed);
    Done {
        ticket,
        outcome,
        queued: start.duration_since(sent),
        elapsed: start.elapsed(),
    }
}

#[derive(Default)]
struct Counts {
    submitted: u64,
    completed: u64,
    fallback: u64,
    refused: u64,
    cancelled: u64,
    timed_out: u64,
    stale: u64,
    failed: u64,
    queue_ns: u128,
    execute_ns: u128,
    capture_ns: u128,
    peak_charge: usize,
}

struct Pool {
    send: Option<sync::SyncSender<Job>>,
    done: mpsc::Receiver<Done>,
    threads: Vec<thread::JoinHandle<()>>,
    activity: Arc<Activity>,
    pending: BTreeMap<u64, Waiter>,
    limit: usize,
    budget: usize,
    charge: usize,
    counts: Counts,
}

impl Pool {
    fn new(workers: usize, limit: usize, budget: usize) -> io::Result<Self> {
        if !(1..=24).contains(&workers)
            || !(workers..=64).contains(&limit)
            || !(65536..=64 * 1024 * 1024).contains(&budget)
        {
            return Err(crate::invalid(
                "Invalid query workers (1..24), limit (workers..64) or bytes (64 KiB..64 MiB)",
            ));
        }
        let (send, input) = sync::sync_channel::<Job>(limit);
        let input = Arc::new(Mutex::new(input));
        let (publish, done) = mpsc::channel(limit);
        let mut pool = Self {
            send: Some(send),
            done,
            threads: Vec::new(),
            activity: Arc::default(),
            pending: BTreeMap::new(),
            limit,
            budget,
            charge: 0,
            counts: Counts::default(),
        };
        for i in 0..workers {
            let input = input.clone();
            let publish = publish.clone();
            let activity = pool.activity.clone();
            let handle = thread::Builder::new()
                .name(format!("indexed-read-{i}"))
                .spawn(move || {
                    loop {
                        // FIFO dequeue only: never hold the receive lock for execution.
                        let job = match input.lock() {
                            Ok(input) => input.recv(),
                            Err(_) => break,
                        };
                        let Ok(job) = job else { break };
                        let done = work(job, &activity);
                        if publish.blocking_send(done).is_err() {
                            break;
                        }
                    }
                })?;
            pool.threads.push(handle);
        }
        Ok(pool)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for waiter in self.pending.values() {
            waiter.cancel.store(true, Ordering::Release);
        }
        self.done.close();
        drop(self.send.take());
        for worker in self.threads.drain(..) {
            let _ = worker.join();
        }
    }
}

pub(super) struct Reads(Option<Box<Pool>>);

fn setting(name: &str, default: usize) -> io::Result<usize> {
    match std::env::var(name) {
        Err(std::env::VarError::NotPresent) => Ok(default),
        Ok(v) if v == "auto" && name == "TITAN_QUERY_WORKERS" => {
            let available = thread::available_parallelism().map_or(1, usize::from);
            Ok((available / 2).clamp(1, 8))
        }
        Ok(v) if v.bytes().all(|b| b.is_ascii_digit()) => {
            v.parse().map_err(|_| crate::invalid(name))
        }
        _ => Err(crate::invalid(name)),
    }
}

impl Reads {
    pub(super) fn open() -> io::Result<Self> {
        let workers = setting("TITAN_QUERY_WORKERS", 0)?;
        if workers == 0 {
            return Ok(Self(None));
        }
        let limit = setting("TITAN_QUERY_LIMIT", workers.saturating_mul(2))?;
        let budget = setting("TITAN_QUERY_BYTES", 16 * 1024 * 1024)?;
        Ok(Self(Some(Box::new(Pool::new(workers, limit, budget)?))))
    }

    pub(super) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(super) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.pending.len())
    }

    pub(super) fn status(&self) -> Value {
        let Some(p) = &self.0 else {
            return json!({"workers":0});
        };
        let c = &p.counts;
        json!({
            "workers":p.threads.len(), "limit":p.limit, "outstanding":p.pending.len(),
            "active":p.activity.active.load(Ordering::Relaxed),
            "peak_active":p.activity.peak.load(Ordering::Relaxed),
            "budget_bytes":p.budget, "charged_bytes":p.charge, "peak_charged_bytes":c.peak_charge,
            "submitted":c.submitted, "completed":c.completed,"fallback":c.fallback,
            "busy":c.refused, "cancelled":c.cancelled,"timed_out":c.timed_out,
            "stale":c.stale,"worker_failed":c.failed, "queue_ns":c.queue_ns,
            "execute_ns":c.execute_ns,"capture_ns":c.capture_ns,
        })
    }

    pub(super) async fn next(&mut self) -> io::Result<Done> {
        match &mut self.0 {
            None => std::future::pending().await,
            Some(p) => p
                .done
                .recv()
                .await
                .ok_or_else(|| io::Error::other("query workers stopped")),
        }
    }
}

fn expired() -> Value {
    error("TIMEOUT", "Indexed read expired; safe to retry.")
}

impl Node {
    /// Called only from finish_read *after* current-term quorum and apply.
    /// The already-authorized query is consumed exactly once, with its own
    /// bindings and reply. No prepared plans, credentials or grants cross jobs.
    pub(super) fn delegate_query(&mut self, job: ReadJob, term: u64) -> Option<ReadJob> {
        let Some(pool) = &mut self.parallel.0 else {
            return Some(job);
        };
        let start = Instant::now();
        let view = self.engine.capture_indexed_read(&job.command);
        pool.counts.capture_ns += start.elapsed().as_nanos();
        let Some((head, view)) = view else {
            pool.counts.fallback += 1;
            return Some(job);
        };
        let deadline = job.received + READ_TIMEOUT;
        if Instant::now() >= deadline {
            pool.counts.timed_out += 1;
            self.metrics.timed_out += 1;
            self.metrics.complete(job.received, false);
            let _ = job.reply.send(expired());
            return None;
        }
        let charge = view.charge();
        let index = self.engine.applied_index();
        if let Some(id) = pool
            .counts
            .submitted
            .checked_add(1)
            .filter(|_| pool.pending.len() < pool.limit && charge <= pool.budget - pool.charge)
        {
            let ticket = Ticket {
                id,
                term,
                index,
                head,
            };
            let cancel = Arc::new(AtomicBool::new(false));
            let work = Job {
                ticket,
                view,
                deadline,
                cancel: cancel.clone(),
                sent: Instant::now(),
            };
            // No other actor turn can consume completion before registration.
            if let Some(send) = &pool.send {
                if send.try_send(work).is_ok() {
                    pool.pending.insert(
                        id,
                        Waiter {
                            ticket,
                            reply: Some(job.reply),
                            cancel,
                            received: job.received,
                            charge,
                        },
                    );
                    pool.charge += charge;
                    pool.counts.peak_charge = pool.counts.peak_charge.max(pool.charge);
                    pool.counts.submitted = id;
                    return None;
                }
            }
        }
        pool.counts.refused += 1;
        self.metrics.complete(job.received, false);
        let _ = job.reply.send(error(
            "BUSY",
            "Indexed read capacity reached; safe to retry.",
        ));
        None
    }

    /// Keep a cancelled slot and its full reservation until the worker has
    /// dropped the actual input/result. Take the reply exactly once.
    pub(super) fn expire_parallel(&mut self) {
        let Some(pool) = &mut self.parallel.0 else {
            return;
        };
        for w in pool.pending.values_mut() {
            let Some(tx) = &w.reply else {
                continue;
            };
            let response = if tx.is_closed() {
                pool.counts.cancelled += 1;
                None
            } else if self.raft.role != Role::Leader
                || self.raft.stable.current_term != w.ticket.term
                || self.engine.applied_index() < w.ticket.index
            {
                pool.counts.stale += 1;
                Some(
                    json!({"ok":false,"error":"SQL requires a leader","code":"NOT_LEADER",
                    "leader_id":self.raft.leader_id,"term":self.raft.stable.current_term}),
                )
            } else if w.received.elapsed() >= READ_TIMEOUT {
                pool.counts.timed_out += 1;
                self.metrics.timed_out += 1;
                Some(expired())
            } else {
                continue;
            };
            w.cancel.store(true, Ordering::Release);
            self.metrics.complete(w.received, false);
            if let (Some(tx), Some(msg)) = (w.reply.take(), response) {
                let _ = tx.send(msg);
            }
        }
    }

    pub(super) fn finish_parallel(&mut self, done: Done) -> io::Result<()> {
        self.expire_parallel(); // includes the queued result on a term change
        let p = self
            .parallel
            .0
            .as_mut()
            .ok_or_else(|| crate::invalid("unexpected query completion"))?;
        let w = p
            .pending
            .remove(&done.ticket.id)
            .filter(|w| w.ticket == done.ticket)
            .ok_or_else(|| crate::invalid("query ticket mismatch"))?;
        p.charge -= w.charge;
        p.counts.completed += 1;
        p.counts.queue_ns += done.queued.as_nanos();
        p.counts.execute_ns += done.elapsed.as_nanos();
        self.metrics.read_execute.record(done.elapsed);
        if matches!(done.outcome, Outcome::Failed) {
            p.counts.failed += 1;
        }
        let Some(tx) = w.reply else {
            return Ok(());
        };
        // Linearized at capture. Later writes may have advanced the head;
        // never label older rows with the actor's current applied index.
        let response = if w.received.elapsed() >= READ_TIMEOUT {
            p.counts.timed_out += 1;
            self.metrics.timed_out += 1;
            expired()
        } else {
            match done.outcome {
                Outcome::Finished(Ok(data)) => {
                    let mut answer = json!({"ok":true,"index":w.ticket.index,
                        "term":w.ticket.term,"read_path":"quorum"});
                    answer["result"] = data;
                    answer
                }
                Outcome::Finished(Err(msg)) => error("SQL_ERROR", &msg),
                Outcome::Failed | Outcome::Cancelled => {
                    error("QUERY_WORKER_FAILED", "No result; safe to retry.")
                }
            }
        };
        self.metrics.complete(w.received, response["ok"] == true);
        let _ = tx.send(response);
        Ok(())
    }
}
