//! Single-writer Raft node. The transition boundary is always
//! compute -> durably persist -> emit peer actions -> durably apply -> client.
mod durable;
mod group;
mod maintenance;
mod metrics;
mod parallel;
#[cfg(test)]
mod tests;
mod transport;

use crate::protocol::{error, ok, Command, Credentials};
use crate::Config;
use durable::Journal;
use metrics::Metrics;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use titan::raft::{Actions, Raft, Role, Rpc, MAX_SNAPSHOT_BYTES};
use titan::tx::Engine;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{interval, MissedTickBehavior};
use transport::{Link, Network, Route};

const TICK: Duration = Duration::from_millis(50);
const PROPOSAL_TIMEOUT: Duration = Duration::from_secs(5);
const READ_POLL: Duration = Duration::from_millis(4);
const READ_RETRANSMIT: Duration = Duration::from_millis(65);
const READ_TIMEOUT: Duration = Duration::from_secs(3);
const COMPACT_AFTER: u64 = 1_024;
const COMPACT_RETRY_ADVANCE: u64 = 64;

struct Envelope {
    command: Command,
    reply: oneshot::Sender<Value>,
    received: Instant,
}
enum Inbound {
    Client(Envelope),
    Stream {
        from: u64,
        rpc: Rpc,
        generation: Option<u64>,
        route: Route,
    },
    Peer {
        from: u64,
        rpc: Rpc,
        generation: Option<u64>,
    },
}
struct Pending {
    term: u64,
    received: Instant,
    reply: oneshot::Sender<Value>,
}

struct ReadJob {
    command: Value,
    received: Instant,
    reply: oneshot::Sender<Value>,
}
struct ReadRound {
    context: u64,
    term: u64,
    min_index: u64,
    sent: Instant,
    started: Instant,
    voters: BTreeSet<u64>,
    jobs: Vec<ReadJob>,
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn role(role: Role) -> &'static str {
    match role {
        Role::Follower => "follower",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

fn operation(command: &Value) -> &'static str {
    if command.is_null() {
        return "noop";
    }
    // Never log arbitrary SQL text, arguments, coverage tokens or identifiers.
    let first = command
        .get("sql")
        .and_then(Value::as_str)
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or_default();
    for keyword in [
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "EXPLAIN",
        "CREATE",
        "DROP",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT",
        "RELEASE",
        "WITH",
    ] {
        if first.eq_ignore_ascii_case(keyword) {
            return keyword;
        }
    }
    "sql"
}

struct Node {
    raft: Raft,
    journal: Journal,
    // Drop order matters: Engine cancels outstanding captures, worker joins,
    // then (last field) the directory ownership lock is released.
    engine: group::EngineSlot,
    group: group::Batches,
    maintenance: maintenance::Maintenance,
    pending: BTreeMap<u64, Pending>,
    parallel: parallel::Reads,
    read_queue: Vec<ReadJob>,
    read_round: Option<ReadRound>,
    read_context: u64,
    quorum: usize,
    quorum_rounds: u64,
    snapshot_deferred: Option<(u64, usize)>,
    links: BTreeMap<u64, Link>,
    network: Arc<Network>,
    metrics: Metrics,
    events: VecDeque<Value>,
    last_role: (Role, u64, Option<u64>),
    internal: bool,
    _lock: fs::File,
}

pub(crate) fn lock_data_dir(path: &std::path::Path) -> io::Result<fs::File> {
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.join("node.lock"))?;
    lock.try_lock()
        .map_err(|e| io::Error::other(format!("Cannot lock node directory: {e}")))?;
    Ok(lock)
}

pub(crate) fn reject_typed_lab_node_dir(data: &std::path::Path) -> io::Result<()> {
    titan::storage::reject_offline_typed_lab_dir(data)?;
    titan::storage::reject_offline_typed_lab_dir(&data.join("engine"))
}

impl Node {
    fn open(cfg: &Config, network: Arc<Network>) -> io::Result<Self> {
        reject_typed_lab_node_dir(&cfg.data)?;
        let parallel = parallel::Reads::open()?;
        fs::create_dir_all(&cfg.data)?;
        let lock = lock_data_dir(&cfg.data)?;
        let policy = maintenance::Policy::load(cfg.id)?;
        policy.preflight(&cfg.data.join("engine"))?;
        let voters = cfg.peers.keys().copied().collect::<Vec<_>>();
        let quorum = voters.len() / 2 + 1;
        let group = group::Batches::load(voters.len())?;
        let (journal, stable) = Journal::open(&cfg.data.join("raft"), cfg.id, &voters)?;
        let mut raft = Raft::try_new(cfg.id, voters, stable, rand::random()).map_err(crate::invalid)?;
        if network.pipeline {
            raft.enable_pull_replication();
        }
        let mut engine = Engine::open(cfg.data.join("engine"))?;
        if std::env::var("TITAN_INCREMENTAL_SQL").as_deref() == Ok("1") {
            engine.enable_incremental();
        }
        if engine.applied_index() > raft.stable.commit_index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "applied index exceeds durable commit",
            ));
        }
        let maintenance = maintenance::Maintenance::open(policy, &mut engine)?;
        let links = cfg
            .peers
            .iter()
            .filter(|(id, _)| **id != cfg.id)
            .map(|(&id, addr)| (id, Link::new(id, addr.clone(), network.clone())))
            .collect();
        let last_role = (raft.role, raft.stable.current_term, raft.leader_id);
        let mut node = Self {
            raft,
            journal,
            engine: group::EngineSlot::new(engine),
            group,
            maintenance,
            links,
            network,
            last_role,
            pending: BTreeMap::new(),
            parallel,
            read_queue: Vec::new(),
            read_round: None,
            read_context: 0,
            quorum,
            quorum_rounds: 0,
            snapshot_deferred: None,
            metrics: Metrics::new(),
            events: VecDeque::new(),
            internal: cfg.internal,
            _lock: lock,
        };
        node.restore_snapshot()?;
        let replayed = node.raft.stable.commit_index - node.engine.applied_index();
        node.apply_committed()?;
        node.event(
            "startup",
            format!("Durable state loaded; replayed {replayed} entries"),
        );
        Ok(node)
    }

    fn event(&mut self, kind: &str, detail: String) {
        let event = json!({
            "ts_ms":now_ms(), "kind":kind, "detail":detail, "node":self.raft.id,
            "term":self.raft.stable.current_term, "commit":self.raft.stable.commit_index,
            "role":role(self.raft.role),
        });
        if self.events.len() >= 128 {
            self.events.pop_front();
        }
        // Container logs preserve redacted lifecycle/commit records beyond the bounded live ring.
        eprintln!("{event}");
        self.events.push_back(event);
    }

    fn status(&mut self) -> Value {
        let maintenance = self.maintenance_status();
        let raft = &self.raft;
        let stable = &raft.stable;
        let engine = self.engine.stats();
        let peers = self
            .links
            .iter()
            .map(|(&id, link)| link.status(id, raft.match_index.get(&id)))
            .collect::<Vec<_>>();
        let start = stable.log.len().saturating_sub(32);
        let log = stable.log.iter().enumerate().skip(start).map(|(i, entry)| {
            let index = stable.base_index() + i as u64 + 1;
            json!({"index":index, "term":entry.term, "kind":operation(&entry.command), "committed":index <= stable.commit_index})
        }).collect::<Vec<_>>();
        let metrics =
            self.metrics
                .sample(&self.network.counters, self.pending.len(), self.internal);
        json!({
            "raft_pipeline":self.network.pipeline,
            "replication_tx_frame_bytes":self.network.counters.replication_tx.load(std::sync::atomic::Ordering::Relaxed),
            "id":raft.id, "role":role(raft.role), "leader_id":raft.leader_id,
            "term":stable.current_term, "voted_for":stable.voted_for,
            "commit_index":stable.commit_index, "applied_index":self.engine.applied_index(),
            "last_log_index":stable.last_index(), "snapshot_index":stable.base_index(),
            "retained_log_entries":stable.log.len(), "log":log, "peers":peers, "events":self.events,
            "snapshot_compaction_deferred":self.snapshot_deferred.filter(|(i,_)|*i>stable.base_index())
                .map(|(i,limit)|json!({"applied_index":i,"byte_limit":limit,"retry_at":i.saturating_add(COMPACT_RETRY_ADVANCE).max(stable.base_index().saturating_add(COMPACT_AFTER))})),
            "security":self.network.security_status(), "quorum_read_rounds":self.quorum_rounds,
            "parallel_reads":self.parallel.status(),
            "metrics":metrics, "catalog":engine["catalog"], "engine":engine,
            "maintenance":maintenance, "storage":self.journal.store.stats(),
            "group_commit":self.group
        })
    }

    fn client(&mut self, envelope: Envelope) -> io::Result<()> {
        let Envelope {
            command,
            reply,
            received,
        } = envelope;
        if reply.is_closed() {
            return Ok(());
        }
        let result = match command {
            Command::Status => ok(self.status()),
            Command::MaintenanceStatus => ok(self.maintenance_status()),
            Command::EngineCheckpoint => self.engine_checkpoint()?,
            Command::Checkpoint => return self.manual_checkpoint(reply),
            Command::Partition {
                peer,
                blocked,
                direction,
                delay_ms,
                drop_pct,
            } => {
                if let Some(link) = self.links.get_mut(&peer) {
                    link.change(direction, blocked, delay_ms, drop_pct);
                    let status = link.status(peer, self.raft.match_index.get(&peer));
                    self.event(
                        "link",
                        format!(
                            "Peer {peer}: in={} out={} delay={delay_ms}ms drop={drop_pct}%",
                            status["in_blocked"], status["out_blocked"]
                        ),
                    );
                    ok(status)
                } else {
                    error("BAD_REQUEST", "Expected another node in this cluster")
                }
            }
            Command::Query(query) => {
                self.metrics.sql_requests += 1;
                if self.raft.role != Role::Leader {
                    self.redirect()
                } else if self.read_queue.len()
                    + self.parallel.len()
                    + self.read_round.as_ref().map_or(0, |r| r.jobs.len())
                    >= 64
                {
                    error("BUSY", "Limit of 64 outstanding quorum reads")
                } else {
                    self.read_queue.push(ReadJob {
                        command: query,
                        received,
                        reply,
                    });
                    return if self.read_round.is_none() {
                        self.read_tick()
                    } else {
                        Ok(())
                    };
                }
            }
            Command::Sql(query) => {
                self.metrics.sql_requests += 1;
                if self.raft.role == Role::Leader
                    && self.maintenance.reject_new_proposal(&self.engine)
                {
                    json!({"ok":false,"code":"BUSY","reason":"MAINTENANCE_DEBT","proposed":false,
                        "error":"Proposal not submitted: local WAL admission watermark reached"})
                } else if self.pending.len() >= 24 {
                    error("BUSY", "Limit of 24 outstanding proposals")
                } else if let Some((index, actions)) = self.raft.propose(query) {
                    self.pending.insert(
                        index,
                        Pending {
                            term: self.raft.stable.current_term,
                            received,
                            reply,
                        },
                    );
                    return self.flush(actions);
                } else {
                    json!({"ok":false,"error":"SQL requires a leader","code":"NOT_LEADER",
                        "leader_id":self.raft.leader_id, "term":self.raft.stable.current_term})
                }
            }
            Command::Replay(_) | Command::Raft(_, _) => {
                error("BAD_REQUEST", "Invalid client command")
            }
        };
        let _ = reply.send(result);
        Ok(())
    }

    fn redirect(&self) -> Value {
        json!({"ok":false,"error":"SQL requires a leader","code":"NOT_LEADER",
            "leader_id":self.raft.leader_id,"term":self.raft.stable.current_term})
    }

    fn emit(&mut self, actions: Actions) {
        for (to, rpc) in actions {
            if let Some(link) = self.links.get_mut(&to) {
                link.send(rpc);
            }
        }
    }

    fn restore_snapshot(&mut self) -> io::Result<()> {
        if let Some(snapshot) = &self.raft.stable.snapshot {
            if snapshot.index > self.engine.applied_index() {
                let index = snapshot.index;
                // The old cut must never be selected after logical replacement.
                self.maintenance.cancel(&mut self.engine)?;
                self.engine
                    .install_snapshot(index, snapshot.data.as_slice())?;
                if self.engine.applied_index() != index {
                    return Err(crate::invalid(
                        "snapshot installation did not advance applied index",
                    ));
                }
                self.event(
                    "snapshot-installed",
                    format!("Restored engine through index {index}"),
                );
            }
        }
        Ok(())
    }

    fn compact_applied(&mut self) -> io::Result<bool> {
        self.compact_applied_to(MAX_SNAPSHOT_BYTES)
    }

    fn should_compact(&self) -> bool {
        let index = self.engine.applied_index();
        index.saturating_sub(self.raft.stable.base_index()) >= COMPACT_AFTER
            && self
                .snapshot_deferred
                .is_none_or(|(last, _)| index >= last.saturating_add(COMPACT_RETRY_ADVANCE))
    }

    fn compact_applied_to(&mut self, limit: usize) -> io::Result<bool> {
        let index = self.engine.applied_index();
        if index <= self.raft.stable.base_index() {
            self.snapshot_deferred = None;
            return Ok(true);
        }
        let Some(snapshot) = self.engine.export_snapshot_with_limit(limit)? else {
            if self.snapshot_deferred != Some((index, limit)) {
                self.event("snapshot-deferred",format!("Raft snapshot through {index} exceeds the {limit}-byte bound; retained log is unchanged"));
            }
            self.snapshot_deferred = Some((index, limit));
            return Ok(false);
        };
        self.raft.compact(index, snapshot).map_err(crate::invalid)?;
        self.flush(vec![])?;
        self.snapshot_deferred = None;
        self.event(
            "snapshot-compacted",
            format!("Durable Raft snapshot through {index}"),
        );
        Ok(true)
    }

    fn cancel_reads(&mut self) {
        let reply = self.redirect();
        let mut jobs = std::mem::take(&mut self.read_queue);
        if let Some(round) = self.read_round.take() {
            jobs.extend(round.jobs);
        }
        for job in jobs {
            self.metrics.complete(job.received, false);
            let _ = job.reply.send(reply.clone());
        }
    }

    fn finish_read(&mut self) {
        self.expire_parallel();
        let Some(round) = &self.read_round else {
            return;
        };
        if self.raft.role != Role::Leader || round.term != self.raft.stable.current_term {
            self.cancel_reads();
            return;
        }
        if round.voters.len() < self.quorum || self.engine.applied_index() < round.min_index {
            return;
        }
        let Some(round) = self.read_round.take() else {
            return;
        };
        self.quorum_rounds += 1;
        self.metrics.read_barrier.record(round.started.elapsed());
        for job in round.jobs {
            if job.reply.is_closed() {
                continue;
            }
            let Some(job) = self.delegate_query(job, round.term) else {
                continue;
            };
            let execution = Instant::now();
            let response = match self.engine.read_committed(&job.command) {
                Ok(data) => {
                    json!({"ok":true,"index":self.engine.applied_index(),"term":round.term,"read_path":"quorum","result":data})
                }
                Err(msg) => error("SQL_ERROR", &msg),
            };
            self.metrics.read_execute.record(execution.elapsed());
            self.metrics.complete(job.received, response["ok"] == true);
            let _ = job.reply.send(response);
        }
    }

    fn expire_read_jobs(jobs: &mut Vec<ReadJob>, metrics: &mut Metrics) {
        let mut kept = Vec::new();
        for job in jobs.drain(..) {
            if job.reply.is_closed() {
                continue;
            }
            if job.received.elapsed() >= READ_TIMEOUT {
                metrics.timed_out += 1;
                metrics.complete(job.received, false);
                let _ = job.reply.send(error(
                    "TIMEOUT",
                    "No quorum confirmed this read; safe to retry.",
                ));
            } else {
                kept.push(job);
            }
        }
        *jobs = kept;
    }

    fn read_tick(&mut self) -> io::Result<()> {
        self.expire_parallel();
        if self.read_round.is_none() && self.read_queue.is_empty() {
            return Ok(());
        }
        if self.raft.role != Role::Leader
            || self
                .read_round
                .as_ref()
                .is_some_and(|r| r.term != self.raft.stable.current_term)
        {
            self.cancel_reads();
            return Ok(());
        }
        Self::expire_read_jobs(&mut self.read_queue, &mut self.metrics);
        if let Some(round) = self.read_round.as_mut() {
            Self::expire_read_jobs(&mut round.jobs, &mut self.metrics);
            if round.jobs.is_empty() {
                self.read_round = None;
            } else if round.voters.len() < self.quorum && round.sent.elapsed() >= READ_RETRANSMIT {
                if let Some((_, actions)) = self.raft.start_read(round.context) {
                    round.sent = Instant::now();
                    self.emit(actions);
                }
                return Ok(());
            }
        }
        self.finish_read();
        if self.read_round.is_none() && !self.read_queue.is_empty() {
            let context = self
                .read_context
                .checked_add(1)
                .ok_or_else(|| crate::invalid("read context overflow"))?;
            if let Some((min_index, actions)) = self.raft.start_read(context) {
                self.read_context = context;
                self.read_round = Some(ReadRound {
                    context,
                    term: self.raft.stable.current_term,
                    min_index,
                    sent: Instant::now(),
                    started: Instant::now(),
                    voters: BTreeSet::from([self.raft.id]),
                    jobs: std::mem::take(&mut self.read_queue),
                });
                self.emit(actions);
                self.finish_read();
            }
        }
        Ok(())
    }

    fn apply_committed(&mut self) -> io::Result<()> {
        let first = self.engine.applied_index() + 1;
        let end = self.raft.stable.commit_index;
        let mut grouped = self.apply_local_group(first, end)?;
        for index in first..=end {
            let entry = self
                .raft
                .stable
                .entry(index)
                .ok_or_else(|| crate::invalid("missing committed log entry"))?;
            let term = entry.term;
            let kind = operation(&entry.command);
            let result = if let Some(results) = &mut grouped {
                results.next().ok_or_else(|| crate::invalid("missing grouped outcome"))?
            } else {
                let started = Instant::now();
                let result = self.engine.apply(index, &entry.command)?;
                self.metrics.engine_apply.record(started.elapsed());
                if self.engine.applied_index() != index {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "state machine index did not advance",
                    ));
                }
                result
            };
            self.metrics.applied += 1;
            let outcome = if result.is_ok() {
                "applied"
            } else {
                "rejected"
            };
            if let Some(waiter) = self.pending.remove(&index) {
                // In Raft an entry is identified by (index,term), never index alone.
                let reply = if waiter.term != term {
                    error(
                        "LEADERSHIP_CHANGED",
                        "Proposal was replaced by a later leader",
                    )
                } else {
                    match result {
                        Ok(data) => json!({"ok":true,"index":index,"term":term,"result":data}),
                        Err(msg) => {
                            let code = if entry.command["guarded_request"] == true {
                                if msg.starts_with("REQUEST_EXPIRED:") {
                                    "REQUEST_EXPIRED"
                                } else if msg.starts_with("REQUEST_ID_WINDOW_TOO_FAR:") {
                                    "REQUEST_ID_WINDOW_TOO_FAR"
                                } else if msg
                                    .starts_with("request_id reused with a different command")
                                {
                                    "REQUEST_ID_CONFLICT"
                                } else {
                                    "SQL_ERROR"
                                }
                            } else {
                                "SQL_ERROR"
                            };
                            json!({"ok":false,"code":code,"error":msg,"index":index,"term":term})
                        }
                    }
                };
                self.metrics.complete(waiter.received, reply["ok"] == true);
                let _ = waiter.reply.send(reply);
            }
            self.event("commit", format!("#{index} {kind} {outcome}"));
        }
        Ok(())
    }

    fn flush(&mut self, actions: Actions) -> io::Result<()> {
        if self.raft.take_dirty() {
            let started = Instant::now();
            self.journal.persist(&self.raft.stable)?;
            self.metrics.journal_persist.record(started.elapsed());
        }
        // Install the durably published snapshot before acknowledging it or applying a suffix.
        self.restore_snapshot()?;
        self.emit(actions);
        // No pipelined send can precede the same persist/restore boundary.
        if self.network.pipeline {
            for link in self.links.values_mut() {
                link.pump(&self.raft)?;
            }
        }
        let state = (
            self.raft.role,
            self.raft.stable.current_term,
            self.raft.leader_id,
        );
        if state != self.last_role {
            self.last_role = state;
            self.event(
                "role",
                format!(
                    "{} in term {}; leader {}",
                    role(state.0),
                    state.1,
                    state
                        .2
                        .map_or_else(|| "unknown".into(), |id| id.to_string())
                ),
            );
        }
        self.apply_committed()?;
        self.finish_read();
        let expired = self
            .pending
            .iter()
            .filter_map(|(&index, waiter)| {
                (state.0 != Role::Leader
                    || state.1 != waiter.term
                    || waiter.received.elapsed() >= PROPOSAL_TIMEOUT)
                    .then_some(index)
            })
            .collect::<Vec<_>>();
        for index in expired {
            if let Some(waiter) = self.pending.remove(&index) {
                self.metrics.timed_out += 1;
                let _ = waiter.reply.send(json!({
                    "ok":false, "code":"TIMEOUT","index":index,"term":waiter.term, "leader_id":self.raft.leader_id,
                    "error":"Commit unconfirmed. For guarded SQL, retry the exact same token and body; if expired, reconcile first. Legacy receipt retention is bounded; do not assume a late retry is safe."
                }));
            }
        }
        Ok(())
    }

    fn receive(&mut self, event: Inbound) -> io::Result<()> {
        match event {
            Inbound::Client(envelope) => self.client(envelope),
            Inbound::Peer { from, rpc, generation } => self.receive(Inbound::Stream {
                from, rpc, generation, route: Route::Legacy,
            }),
            Inbound::Stream { from, rpc, generation, route } => {
                let Some(link) = self.links.get_mut(&from) else { return Ok(()) };
                let Some((rpc, route)) = link.accept(from, rpc, generation, route) else {
                    return Ok(());
                };
                match route {
                    Route::Request(tx) => {
                        // Exactly one request-bound reply. Drop the channel (close the
                        // stream) on invalid input, journal/restore or apply failure.
                        let mut replies = self.raft.step(from, rpc);
                        self.flush(vec![])?;
                        if let Some((to, reply)) = replies.pop() {
                            if to == from && replies.is_empty() {
                                self.links.get_mut(&from).unwrap().reply_stream(tx, reply);
                            }
                        }
                        return Ok(());
                    }
                    Route::Response(ticket) => {
                        if !link.complete(&self.raft, ticket, &rpc) {
                            return Ok(());
                        }
                    }
                    Route::Legacy => {}
                }
                let ack = match &rpc {
                    Rpc::ReadAck {
                        term,
                        context,
                        accepted: true,
                    } => Some((*term, *context)),
                    _ => None,
                };
                let actions = self.raft.step(from, rpc);
                self.flush(actions)?;
                if let Some((term, context)) = ack {
                    if self.raft.role == Role::Leader && term == self.raft.stable.current_term {
                        if let Some(round) = &mut self.read_round {
                            if round.term == term && round.context == context {
                                round.voters.insert(from);
                            }
                        }
                        self.finish_read();
                        if self.read_round.is_none() && !self.read_queue.is_empty() {
                            self.read_tick()?;
                        }
                    }
                }
                Ok(())
            }
        }
    }

    async fn drive(&mut self, mut inbox: mpsc::Receiver<Inbound>) -> io::Result<()> {
        // Stagger the maintenance threshold so every voter does not checkpoint
        // the same batch simultaneously. Journal stays synchronous; the
        // Engine has its own opt-in policy and explicit failure classification.
        let stagger = (self.raft.id % 7) * 4 * 1024 * 1024;
        let mut clock = interval(TICK);
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut reads = interval(READ_POLL);
        reads.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = clock.tick() => {
                    let actions = self.raft.tick();
                    self.flush(actions)?;
                    if self.should_compact() {
                        let _ = self.compact_applied()?;
                    }
                    let engine = self.maintenance.tick(&mut self.engine)?;
                    let journal = self.journal.store.checkpoint_if_needed(32 * 1024 * 1024 + stagger)?;
                    if engine || journal {
                        self.event("checkpoint", format!("WAL threshold reached: engine={engine}, raft={journal}"));
                    }
                }
                ready = self.maintenance.next() => self.finish_maintenance(ready?)?,
                ready = self.parallel.next() => self.finish_parallel(ready?)?,
                _ = reads.tick() => self.read_tick()?,
                event = inbox.recv() => {
                    match event {
                        Some(event) => self.dispatch_group(event, &mut inbox).await?,
                        None => return Err(io::Error::other("network actor closed")),
                    }
                }
            }
        }
    }
}

async fn shutdown_signal(_background: bool) -> io::Result<()> {
    #[cfg(unix)]
    if _background {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate())?;
        return tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            result = term.recv() => result.ok_or_else(|| io::Error::other("SIGTERM handler closed")),
        };
    }
    tokio::signal::ctrl_c().await
}

pub async fn run(cfg: Config, credentials: Credentials) -> io::Result<()> {
    let (sender, inbox) = mpsc::channel(64);
    let mut network = Network::new(credentials, sender, cfg.id, cfg.internal);
    network.pipeline = match std::env::var("TITAN_RAFT_PIPELINE") {
        Err(std::env::VarError::NotPresent) => false,
        Ok(v) if v == "0" => false,
        Ok(v) if v == "1" => true,
        _ => return Err(crate::invalid("TITAN_RAFT_PIPELINE must be 0 or 1")),
    };
    let network = Arc::new(network);
    let mut node = Node::open(&cfg, network.clone())?;
    let listener = TcpListener::bind(cfg.bind).await?;
    node.event(
        "listen",
        format!("Node {} listening at {}", cfg.id, cfg.bind),
    );
    let background = node.maintenance.has_worker() || node.parallel.enabled();
    let mut accept = tokio::spawn(network.listen(listener));
    let result = tokio::select! {
        r = node.drive(inbox) => r,
        r = &mut accept => r.unwrap_or_else(|e| Err(io::Error::other(e))),
        r = shutdown_signal(background) => r,
    };
    accept.abort();
    // Never join in the serving actor. The blocking teardown retains node.lock
    // through final mailbox disposal and cancellation even on fail-stop.
    let stopped = tokio::task::spawn_blocking(move || {
        let mut node = node;
        drop(node.engine);
        node.maintenance.stop()
    })
    .await
    .map_err(io::Error::other)?;
    result.and(stopped)
}

#[cfg(test)]
mod phase3_consistency;
