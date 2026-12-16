//! Deterministic virtual-clock harness for the exact Raft production core.
//! Events can be regenerated from a seed without any wall clock, network,
//! process control, filesystem writes, external RNG, or SQL dependencies.
//!
//! The storage model has atomic fsync: a fault drops the attempted write
//! together with all unsent effects, and forces a reboot from the last image.
//! Real torn bytes, checksums and durable application require separate tests.

pub mod register;

use super::{Actions, Entry, Raft, Rng, Role, Rpc, Stable};
use register::{Call, Operation};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const N: usize = 5;
const VOTERS: [u64; N] = [1, 2, 3, 4, 5];
const HEAL: u64 = 150;
const LIMIT: u64 = 450;
const FINAL_MARKER: u64 = 1_000_000;
const PARTITIONS: u16 = 1;
const LOSS: u16 = 1 << 1;
const DUPLICATION: u16 = 1 << 2;
const LATENCY: u16 = 1 << 3;
const CLOCK_SKEW: u16 = 1 << 4;
const CRASHES: u16 = 1 << 5;
const DISK_ERRORS: u16 = 1 << 6;
const ALL_FAULTS: u16 = (1 << 7) - 1;
const NAMES: [&str; 7] = [
    "partitions",
    "loss",
    "duplication",
    "latency",
    "clock-skew",
    "crashes",
    "disk-errors",
];

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Event {
    pub tick: u64,
    pub node: u64,
    pub kind: String,
    pub detail: String,
    pub term: u64,
    pub commit: u64,
    pub role: String,
}

#[derive(Default, Debug, Clone, Eq, PartialEq, Serialize)]
pub struct Report {
    pub seed: u64,
    pub ticks: u64,
    pub deliveries: u64,
    pub drops: u64,
    pub duplicates: u64,
    pub crashes: u64,
    pub disk_failures: u64,
    pub elections: u64,
    pub proposals: u64,
    pub committed_commands: u64,
    pub final_index: u64,
    pub writes_completed: u64,
    pub compactions: u64,
    pub installations: u64,
    pub reads_completed: u64,
}

struct Packet {
    due: u64,
    src: usize,
    dst: usize,
    rpc: Rpc,
}

#[derive(Debug, Copy, Clone)]
enum Link {
    Normal,
    Split(usize, usize),
    OneWay(usize),
}

impl Link {
    fn blocked(self, src: usize, dst: usize) -> bool {
        match self {
            Self::Normal => false,
            Self::Split(a, b) => [a, b].contains(&src) != [a, b].contains(&dst),
            Self::OneWay(a) => src == a,
        }
    }
}

struct Lab {
    now: u64,
    fault_mask: u16,
    snapshots: bool,
    client_seq: u64,
    history: BTreeMap<u64, (usize, Operation)>,
    registers: [u64; N],
    rng: Rng,
    nodes: Vec<Raft>,
    // Disk state is deliberately independent of the working copies.
    disk: [Stable; N],
    offline_until: [u64; N],
    bad_disk: [bool; N],
    last_role: [Role; N],
    seen_leader: BTreeMap<u64, u64>,
    prefix: Vec<Entry>,
    applied: [usize; N],
    unique_commands: BTreeSet<u64>,
    packets: Vec<Packet>,
    links: Link,
    report: Report,
    events: Option<Vec<Event>>,
}

macro_rules! event {
    ($self:ident, $node:expr, $kind:expr, $($arg:tt)*) => {
        if $self.events.is_some() {
            $self.record($node, $kind, format!($($arg)*));
        }
    };
}

fn describe(rpc: &Rpc) -> String {
    match rpc {
        Rpc::ReadProbe { term, context } => format!("ReadProbe t{term} context={context}"),
        Rpc::ReadAck {
            term,
            context,
            accepted,
        } => format!("ReadAck t{term} context={context} accepted={accepted}"),
        Rpc::InstallSnapshot {
            term,
            header,
            offset,
            bytes,
        } => format!(
            "InstallSnapshot t{term} index={} offset={offset} bytes={}",
            header.index,
            bytes.len()
        ),
        Rpc::SnapshotAck {
            term,
            index,
            next,
            installed,
            ..
        } => format!("SnapshotAck t{term} index={index} next={next} installed={installed}"),
        Rpc::RequestVote {
            term,
            last_index,
            last_term,
        } => {
            format!("RequestVote t{term} tail={last_index}/{last_term}")
        }
        Rpc::Vote { term, granted } => format!("Vote t{term} granted={granted}"),
        Rpc::AppendEntries {
            term,
            prev_index,
            prev_term,
            entries,
            leader_commit,
        } => {
            format!("AppendEntries t{term} prev={prev_index}/{prev_term} count={} commit={leader_commit}", entries.len())
        }
        Rpc::AppendReply {
            term,
            success,
            index,
            ..
        } => {
            format!("AppendReply t{term} accepted={success} index={index}")
        }
    }
}

impl Lab {
    fn new(seed: u64, trace: bool, fault_mask: u16) -> Self {
        let mut rng = Rng(seed);
        let nodes = VOTERS
            .into_iter()
            .map(|id| Raft::new(id, VOTERS.to_vec(), Stable::default(), rng.next()))
            .collect();
        Self {
            now: 0,
            fault_mask,
            snapshots: false,
            client_seq: 0,
            history: BTreeMap::new(),
            registers: [0; N],
            rng,
            nodes,
            disk: std::array::from_fn(|_| Stable::default()),
            offline_until: [0; N],
            bad_disk: [false; N],
            last_role: [Role::Follower; N],
            seen_leader: BTreeMap::new(),
            prefix: vec![],
            applied: [0; N],
            unique_commands: BTreeSet::new(),
            packets: vec![],
            links: Link::Normal,
            report: Report {
                seed,
                ..Report::default()
            },
            events: trace.then(Vec::new),
        }
    }

    fn enabled(&self, fault: u16) -> bool {
        self.fault_mask & fault != 0
    }

    fn record(&mut self, node: Option<usize>, kind: &str, detail: String) {
        let (node, term, commit, role) = match node {
            Some(i) => {
                let s = &self.nodes[i];
                let role = if self.offline_until[i] != 0 {
                    "Offline".to_owned()
                } else {
                    format!("{:?}", s.role)
                };
                (
                    VOTERS[i],
                    self.disk[i].current_term,
                    self.disk[i].commit_index,
                    role,
                )
            }
            None => (0, 0, 0, "Cluster".to_owned()),
        };
        if let Some(trace) = &mut self.events {
            trace.push(Event {
                tick: self.now,
                node,
                kind: kind.to_owned(),
                detail,
                term,
                commit,
                role,
            });
        }
    }

    fn online(&self, i: usize) -> bool {
        self.offline_until[i] == 0
    }

    fn leader(&self) -> Option<usize> {
        (0..N)
            .filter(|&i| self.online(i) && self.nodes[i].role == Role::Leader)
            .max_by_key(|&i| self.nodes[i].stable.current_term)
    }

    fn crash(&mut self, i: usize, delay: u64) {
        if self.online(i) {
            self.report.crashes += 1;
            self.offline_until[i] = self.now + delay;
            self.bad_disk[i] = false;
            event!(
                self,
                Some(i),
                "crash",
                "offline until tick {}",
                self.now + delay
            );
        }
    }

    fn restart(&mut self, i: usize) {
        self.nodes[i] = Raft::new(
            VOTERS[i],
            VOTERS.to_vec(),
            self.disk[i].clone(),
            self.rng.next(),
        );
        self.offline_until[i] = 0;
        self.last_role[i] = Role::Follower;
        event!(
            self,
            Some(i),
            "restart",
            "restored durable term, vote and {} entries",
            self.disk[i].log.len()
        );
    }

    fn network(&mut self, links: Link) {
        self.links = links;
        match links {
            Link::Normal => event!(self, None, "heal", "all links enabled"),
            Link::Split(a, b) => event!(
                self,
                None,
                "partition",
                "isolate {{n{},n{}}} from remaining voters",
                a + 1,
                b + 1
            ),
            Link::OneWay(a) => event!(
                self,
                None,
                "partition",
                "drop traffic originating at n{}",
                a + 1
            ),
        }
    }

    fn faults(&mut self) {
        match self.now {
            32 | 100 if self.enabled(PARTITIONS) => {
                let first = self.leader().unwrap_or(0);
                let second = (first + 1 + self.rng.next() as usize % (N - 1)) % N;
                self.network(Link::Split(first, second));
            }
            64 if self.enabled(CRASHES) => {
                let leader = self.leader().unwrap_or(1);
                self.crash(leader, 12);
            }
            70 if self.enabled(PARTITIONS) => self.network(Link::OneWay(self.rng.0 as usize % N)),
            79 => {
                self.network(Link::Normal);
                if self.enabled(DISK_ERRORS) {
                    let i = self.leader().unwrap_or(0);
                    self.bad_disk[i] = true;
                    event!(self, Some(i), "fault", "next stable write will fail");
                }
            }
            122 => self.network(Link::Normal),
            133 if self.enabled(CRASHES) => {
                for i in 0..N {
                    self.crash(i, 2 + i as u64);
                }
            }
            HEAL => {
                self.network(Link::Normal);
                self.bad_disk.fill(false);
            }
            _ => {}
        }
        if self.enabled(CRASHES) && (45..130).contains(&self.now) && self.rng.next() % 28 == 0 {
            let i = self.rng.next() as usize % N;
            let delay = 1 + self.rng.next() % 11;
            self.crash(i, delay);
        }
        for i in 0..N {
            if !self.online(i) && (self.now >= self.offline_until[i] || self.now >= HEAL) {
                self.restart(i);
            }
        }
    }

    fn noisy(&self) -> bool {
        (30..HEAL).contains(&self.now)
    }

    fn enqueue(&mut self, src: usize, actions: Actions) {
        for (dest, rpc) in actions {
            let dst = dest as usize - 1;
            if self.links.blocked(src, dst)
                || (self.enabled(LOSS) && self.noisy() && self.rng.next() % 9 == 0)
            {
                self.report.drops += 1;
                event!(self, Some(src), "drop", "to n{dest}: {}", describe(&rpc));
                continue;
            }
            if self.enabled(DUPLICATION) && self.noisy() && self.rng.next() % 13 == 0 {
                let due = self.now + 1 + self.rng.next() % 11;
                self.report.duplicates += 1;
                event!(
                    self,
                    Some(src),
                    "duplicate",
                    "to n{dest} at tick {due}: {}",
                    describe(&rpc)
                );
                self.packets.push(Packet {
                    src,
                    dst,
                    due,
                    rpc: rpc.clone(),
                });
            }
            let due = self.now
                + 1
                + if self.enabled(LATENCY) && self.noisy() {
                    self.rng.next() % 5
                } else {
                    0
                };
            event!(
                self,
                Some(src),
                "send",
                "to n{dest} at tick {due}: {}",
                describe(&rpc)
            );
            self.packets.push(Packet { src, dst, due, rpc });
        }
    }

    // The test state machine stores the register and a chained digest of
    // all entries it actually applied. Never use a copy of the omitted log
    // as the image: the receiver must be able to advance without that log.
    fn image(register: u64, parent: &[u8], suffix: &[Entry]) -> Vec<u8> {
        let mut digest = [0; 32];
        if !parent.is_empty() {
            digest.copy_from_slice(&parent[8..]);
        }
        for e in suffix {
            digest = Sha256::new()
                .chain_update(digest)
                .chain_update(e.term.to_le_bytes())
                .chain_update(e.command.as_u64().unwrap_or(0).to_le_bytes())
                .finalize()
                .into();
        }
        let mut out = register.to_le_bytes().to_vec();
        out.extend_from_slice(&digest);
        out
    }

    fn compact(&mut self, i: usize) -> Result<(), String> {
        let state = &self.disk[i];
        let index = state.commit_index;
        if index <= state.base_index() {
            return Ok(());
        }
        let parent = state
            .snapshot
            .as_ref()
            .map_or(&[][..], |s| s.data.as_slice());
        let data = Self::image(
            self.registers[i],
            parent,
            &state.log[..(index - state.base_index()) as usize],
        );
        self.nodes[i].compact(index, data).map_err(str::to_string)?;
        event!(self, Some(i), "compact", "local through #{index}");
        self.durable(i, vec![])
    }

    fn durable(&mut self, i: usize, actions: Actions) -> Result<(), String> {
        if self.nodes[i].take_dirty() {
            if self.bad_disk[i] {
                self.report.disk_failures += 1;
                event!(
                    self,
                    Some(i),
                    "disk-failure",
                    "discarded write and {} outgoing effects",
                    actions.len()
                );
                self.crash(i, 7);
                return Ok(());
            }
            let stable = &self.nodes[i].stable;
            let old = &self.disk[i];
            stable.validate(&VOTERS).map_err(str::to_string)?;
            if stable.current_term < old.current_term
                || stable.commit_index < old.commit_index
                || (stable.current_term == old.current_term
                    && old.voted_for.is_some()
                    && old.voted_for != stable.voted_for)
            {
                return Err(format!(
                    "term/commit regressed or vote changed on n{}",
                    i + 1
                ));
            }
            let applied = self.applied[i];
            let base = stable.base_index() as usize;
            if base < old.base_index() as usize || base > self.prefix.len() {
                return Err(format!("regressed or uncommitted snapshot on n{}", i + 1));
            }
            if base > old.base_index() as usize {
                let snapshot = stable.snapshot.as_ref().ok_or("missing snapshot")?;
                // Independent oracle: reconstruct the register and digest
                // from the global committed prefix, not any node's image.
                let value = self.prefix[..base]
                    .iter()
                    .rev()
                    .find_map(|e| {
                        let id = e.command.as_u64()?;
                        match self.history.get(&id)?.1.call {
                            Call::Put(v) => Some(v),
                            Call::Get => None,
                        }
                    })
                    .unwrap_or(0);
                if snapshot.term != self.prefix[base - 1].term
                    || snapshot.data.as_slice() != Self::image(value, &[], &self.prefix[..base])
                {
                    return Err(format!("incorrect snapshot on n{}", i + 1));
                }
                if base > applied {
                    self.applied[i] = base;
                    self.registers[i] = u64::from_le_bytes(snapshot.data[..8].try_into().unwrap());
                    self.report.installations += 1;
                } else {
                    self.report.compactions += 1;
                }
            } else if stable.snapshot != old.snapshot {
                return Err(format!("same-index snapshot replaced on n{}", i + 1));
            }
            if base < applied
                && stable.log.get(..applied - base) != Some(&self.prefix[base..applied])
            {
                return Err(format!("overwritten committed prefix on n{}", i + 1));
            }
            self.disk[i].clone_from(stable);
            if base > applied {
                event!(self, Some(i), "install", "installed through #{base}");
            }
            event!(
                self,
                Some(i),
                "persist",
                "vote={:?}, last={}",
                self.disk[i].voted_for,
                self.disk[i].last_index()
            );
            self.verify_commits(i)?;
        } else if self.disk[i] != self.nodes[i].stable {
            return Err(format!("unmarked persistent state change on n{}", i + 1));
        }
        let role = self.nodes[i].role;
        if self.last_role[i] != role {
            self.last_role[i] = role;
            event!(self, Some(i), "role", "became {role:?}");
            if role == Role::Leader {
                self.report.elections += 1;
                let term = self.disk[i].current_term;
                if self.seen_leader.insert(term, VOTERS[i]).is_some() {
                    return Err(format!("second election in term {term}"));
                }
                // A just-elected leader must contain every known committed entry.
                if !self.disk[i]
                    .log
                    .starts_with(&self.prefix[self.disk[i].base_index() as usize..])
                {
                    return Err(format!("leader n{} missing committed history", i + 1));
                }
            }
        }
        self.enqueue(i, actions);
        Ok(())
    }

    fn verify_commits(&mut self, i: usize) -> Result<(), String> {
        let end = self.disk[i].commit_index as usize;
        for pos in self.applied[i]..end {
            let entry = self.disk[i]
                .entry(pos as u64 + 1)
                .ok_or("missing entry to apply")?;
            if pos == self.prefix.len() {
                let copies = self
                    .disk
                    .iter()
                    .filter(|s| s.entry(pos as u64 + 1) == Some(entry))
                    .count();
                if copies <= N / 2 {
                    return Err(format!(
                        "committed index {} had only {copies} durable copies",
                        pos + 1
                    ));
                }
                if !entry.command.is_null() {
                    let id = entry
                        .command
                        .as_u64()
                        .ok_or("malformed simulated command")?;
                    if !self.unique_commands.insert(id) {
                        return Err(format!("command {id} committed twice"));
                    }
                }
                self.prefix.push(entry.clone());
            } else if self.prefix.get(pos) != Some(entry) {
                return Err(format!("conflict at index {} on n{}", pos + 1, i + 1));
            }
            if let Some(id) = entry.command.as_u64() {
                let (origin, op) = self
                    .history
                    .get_mut(&id)
                    .ok_or("commit without invocation")?;
                if let Call::Put(value) = op.call {
                    self.registers[i] = value;
                }
                // A proposal is not an acknowledgement. Complete only on
                // application by its originating leader in that proposal's term.
                if *origin == i
                    && self.nodes[i].role == Role::Leader
                    && self.disk[i].current_term == entry.term
                {
                    if op.response.is_some() {
                        return Err(format!("duplicate completion for {id}"));
                    }
                    self.client_seq += 1;
                    op.response = Some((self.client_seq, self.registers[i]));
                    match op.call {
                        Call::Get => self.report.reads_completed += 1,
                        Call::Put(_) => self.report.writes_completed += 1,
                    }
                    event!(
                        self,
                        Some(i),
                        "response",
                        "client {id} = {}",
                        self.registers[i]
                    );
                }
            }
            self.applied[i] += 1;
            event!(
                self,
                Some(i),
                "commit",
                "apply #{} command={}",
                pos + 1,
                self.disk[i]
                    .entry(pos as u64 + 1)
                    .ok_or("missing entry to trace")?
                    .command
            );
        }
        Ok(())
    }

    fn deliver(&mut self) -> Result<(), String> {
        // Queue order is randomized even for packets due on the same tick.
        let mut due = vec![];
        let mut idx = 0;
        while idx < self.packets.len() {
            if self.packets[idx].due <= self.now {
                due.push(self.packets.swap_remove(idx));
            } else {
                idx += 1;
            }
        }
        while !due.is_empty() {
            let idx = self.rng.next() as usize % due.len();
            let Packet { src, dst, rpc, .. } = due.swap_remove(idx);
            if !self.online(dst) || self.links.blocked(src, dst) {
                self.report.drops += 1;
                event!(
                    self,
                    Some(dst),
                    "drop",
                    "from n{}: {}",
                    src + 1,
                    describe(&rpc)
                );
                continue;
            }
            self.report.deliveries += 1;
            event!(
                self,
                Some(dst),
                "receive",
                "from n{}: {}",
                src + 1,
                describe(&rpc)
            );
            let out = self.nodes[dst].step(VOTERS[src], rpc);
            self.durable(dst, out)?;
        }
        Ok(())
    }

    fn timers(&mut self) -> Result<(), String> {
        for i in 0..N {
            let count = if self.enabled(CLOCK_SKEW) && self.noisy() {
                match self.rng.next() % 12 {
                    0 => 0,
                    1 => 2,
                    _ => 1,
                }
            } else {
                1
            };
            for _ in 0..count {
                if self.online(i) {
                    let out = self.nodes[i].tick();
                    event!(self, Some(i), "timer", "local clock tick");
                    self.durable(i, out)?;
                }
            }
        }
        Ok(())
    }

    fn client(&mut self, i: usize, command: u64) -> Result<(), String> {
        if self.online(i) {
            if let Some((index, out)) = self.nodes[i].propose(Value::from(command)) {
                self.report.proposals += 1;
                self.client_seq += 1;
                let call = if command >= FINAL_MARKER || command % 2 == 1 || self.now % 16 == 0 {
                    Call::Get
                } else {
                    Call::Put(command)
                };
                let op = Operation {
                    call,
                    start: self.client_seq,
                    response: None,
                };
                if self.history.insert(command, (i, op)).is_some() {
                    return Err(format!("duplicate client id {command}"));
                }
                event!(
                    self,
                    Some(i),
                    "propose",
                    "client {command} {call:?} proposed at #{index}"
                );
                self.durable(i, out)?;
            }
        }
        Ok(())
    }

    fn run(&mut self) -> Result<(), String> {
        event!(
            self,
            None,
            "start",
            "virtual 5-voter cluster seed {}",
            self.report.seed
        );
        for tick in 1..=LIMIT {
            self.now = tick;
            self.faults();
            self.deliver()?;
            self.timers()?;
            if self.snapshots && matches!(tick, 29 | 49 | 67 | 91 | 116 | 132 | 158) {
                if let Some(i) = self.leader() {
                    self.compact(i)?;
                }
                let candidate = (self.report.seed.wrapping_add(tick) % N as u64) as usize;
                if self.online(candidate) {
                    self.compact(candidate)?;
                }
            }
            if tick < HEAL && tick % 4 == 0 {
                // Multiple overlapping clients, also addressing a stale
                // isolated leader that may still accept (but not commit).
                for i in 0..N {
                    if self.online(i) && self.nodes[i].role == Role::Leader {
                        self.client(i, tick * 100 + (i * 2) as u64)?;
                        if tick % 12 == 0 {
                            self.client(i, tick * 100 + (i * 2 + 1) as u64)?;
                        }
                    }
                }
            }
            if tick > HEAL + 12 {
                if let Some(i) = self.leader() {
                    // After all partitions heal, issue a fresh barrier and
                    // require convergence of the *entire* durable prefix.
                    if tick % 10 == 0 && self.unique_commands.range(FINAL_MARKER..).next().is_none()
                    {
                        self.client(i, FINAL_MARKER + tick)?;
                    }
                    if self.unique_commands.range(FINAL_MARKER..).next().is_some()
                        && self.disk.iter().all(|d| {
                            d.log == self.prefix[d.base_index() as usize..]
                                && d.commit_index == self.prefix.len() as u64
                        })
                        && self.nodes.iter().all(|n| n.leader_id == Some(VOTERS[i]))
                    {
                        if self.registers.iter().any(|v| *v != self.registers[0]) {
                            return Err("register mismatch after recovery".to_owned());
                        }
                        register::check(self.history.values().map(|(_, op)| *op))?;
                        self.report.ticks = tick;
                        self.report.final_index = self.prefix.len() as u64;
                        self.report.committed_commands = self.unique_commands.len() as u64;
                        event!(
                            self,
                            None,
                            "converged",
                            "all five replicas applied {} entries",
                            self.prefix.len()
                        );
                        return Ok(());
                    }
                }
            }
        }
        Err("no full convergence after fault-free recovery window".to_owned())
    }
}

/// Early termination at the first violation trims trailing irrelevant events.
/// The seed, tick and the recorded event sequence reproduce that prefix.
pub fn inspect(seed: u64) -> (Result<Report, String>, Vec<Event>) {
    inspect_with_snapshots(seed, false)
}

pub fn inspect_with_snapshots(seed: u64, snapshots: bool) -> (Result<Report, String>, Vec<Event>) {
    let mut lab = Lab::new(seed, true, ALL_FAULTS);
    lab.snapshots = snapshots;
    let status = lab.run();
    if let Err(ref error) = status {
        event!(lab, None, "violation", "{error}");
    }
    (status.map(|_| lab.report), lab.events.unwrap_or_default())
}

pub fn replay(seed: u64) -> Result<Vec<Event>, String> {
    let (result, events) = inspect(seed);
    result.map(|_| events)
}

pub fn run(seed: u64) -> Result<Report, String> {
    run_with_snapshots(seed, false)
}

pub fn run_with_snapshots(seed: u64, snapshots: bool) -> Result<Report, String> {
    let mut lab = Lab::new(seed, false, ALL_FAULTS);
    lab.snapshots = snapshots;
    lab.run()
        .map_err(|e| format!("seed {seed}, tick {}: {e}", lab.now))?;
    Ok(lab.report)
}

#[derive(Debug, Serialize)]
pub struct Failure {
    pub seed: u64,
    pub reason: String,
    pub mask: u16,
    pub enabled: Vec<&'static str>,
    pub events: Vec<Event>,
}

/// Greedy 1-minimization over fault *families*, not individual packets.
/// Re-running with fewer fault families can change later RNG consumption;
/// preserve the exact failure reason and export the new concrete history.
fn minimize(mut mask: u16, mut reproduces: impl FnMut(u16) -> bool) -> u16 {
    loop {
        let start = mask;
        for bit in 0..NAMES.len() {
            let trial = mask & !(1 << bit);
            if trial != mask && reproduces(trial) {
                mask = trial;
            }
        }
        if mask == start {
            return mask;
        }
    }
}

/// Returns None on a successful run. On failure, rerun with candidate
/// faults removed and return the smallest greedy reproducer for inspection.
pub fn reduce_failure(seed: u64) -> Option<Failure> {
    let reason = Lab::new(seed, false, ALL_FAULTS).run().err()?;
    let mask = minimize(ALL_FAULTS, |m| {
        Lab::new(seed, false, m).run().err().as_ref() == Some(&reason)
    });
    let mut reduced = Lab::new(seed, true, mask);
    let status = reduced.run();
    if let Err(ref error) = status {
        event!(reduced, None, "violation", "{error}");
    }
    Some(Failure {
        seed,
        reason,
        mask,
        enabled: NAMES
            .into_iter()
            .enumerate()
            .filter_map(|(bit, name)| (mask & (1 << bit) != 0).then_some(name))
            .collect(),
        events: reduced.events.unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn minimizer_keeps_only_the_causal_fault_families() {
        let needed = LOSS | DISK_ERRORS;
        assert_eq!(minimize(ALL_FAULTS, |m| m & needed == needed), needed);
        assert!(reduce_failure(1).is_none());
        for bit in 0..7 {
            Lab::new(1, false, 1 << bit).run().unwrap();
        }
    }
}
