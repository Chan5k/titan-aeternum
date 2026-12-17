//! Fixed-voter Raft, with no IO or wall-clock dependencies.
//!
//! The driver serializes all inputs. After each input, if take_dirty() reports
//! true, the new Stable must be durable *before* any outbound packet, state
//! machine application, or client reply. A failed write is fatal to that
//! incarnation: discard the unpersisted state and its outbound packets.
//! Log positions start at 1; position zero has term zero. Application must
//! treat a null payload as a Raft no-op, not as a user command.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub mod simulation;
mod snapshot;
use snapshot::Staging;
pub use snapshot::{Snapshot, SnapshotMeta, MAX_SNAPSHOT_BYTES};
#[cfg(test)]
mod tests;

pub type Actions = Vec<(u64, Rpc)>;
const MAX_BATCH: usize = 32;
const MAX_BATCH_BYTES: usize = 512 * 1024;
const HEARTBEAT: u64 = 2;
const QUORUM_WINDOW: u64 = 20;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stable {
    pub current_term: u64,
    pub voted_for: Option<u64>,
    /// Absolute positions (base_index, last_index].
    pub log: Vec<Entry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,
    pub commit_index: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub term: u64,
    pub command: Value,
}

impl Stable {
    pub fn validate(&self, members: &[u64]) -> Result<(), &'static str> {
        if self.current_term == u64::MAX {
            return Err("reserved Raft term");
        }
        if let Some(snapshot) = &self.snapshot {
            snapshot.validate()?;
            if snapshot.term > self.current_term {
                return Err("Raft snapshot term exceeds current term");
            }
        }
        if self.commit_index < self.base_index()
            || self
                .base_index()
                .checked_add(self.log.len() as u64)
                .is_none_or(|last| self.commit_index > last || last == u64::MAX)
        {
            return Err("Raft commit outside log boundaries");
        }
        if self.voted_for.is_some_and(|id| !members.contains(&id))
            || (self.voted_for.is_some() && self.current_term == 0)
        {
            return Err("invalid persisted vote");
        }
        if !valid_terms(self.base_term(), &self.log, self.current_term) {
            return Err("invalid persisted Raft term sequence");
        }
        Ok(())
    }

    pub fn base_index(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.index)
    }

    fn base_term(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.term)
    }

    pub fn entry(&self, index: u64) -> Option<&Entry> {
        let offset = index.checked_sub(self.base_index())?.checked_sub(1)?;
        self.log.get(usize::try_from(offset).ok()?)
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.base_index() {
            Some(self.base_term())
        } else {
            self.entry(index).map(|e| e.term)
        }
    }

    pub fn last_index(&self) -> u64 {
        self.base_index() + self.log.len() as u64
    }

    fn tail(&self) -> (u64, u64) {
        (
            self.log
                .last()
                .map_or_else(|| self.base_term(), |entry| entry.term),
            self.last_index(),
        )
    }
}

fn valid_terms(mut prev: u64, entries: &[Entry], term: u64) -> bool {
    for entry in entries {
        if entry.term == 0 || entry.term < prev || entry.term > term {
            return false;
        }
        prev = entry.term;
    }
    true
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum Rpc {
    ReadProbe {
        term: u64,
        context: u64,
    },
    ReadAck {
        term: u64,
        context: u64,
        accepted: bool,
    },
    InstallSnapshot {
        term: u64,
        header: SnapshotMeta,
        offset: u64,
        bytes: Vec<u8>,
    },
    SnapshotAck {
        term: u64,
        index: u64,
        digest: [u8; 32],
        offset: u64,
        next: u64,
        installed: bool,
    },
    RequestVote {
        term: u64,
        last_index: u64,
        last_term: u64,
    },
    Vote {
        term: u64,
        granted: bool,
    },
    AppendEntries {
        term: u64,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<Entry>,
        leader_commit: u64,
    },
    AppendReply {
        term: u64,
        prev_index: u64,
        success: bool,
        // On success the last position in THIS request, not the follower's
        // physical tail. On rejection this is a hint for next_index.
        index: u64,
    },
}

impl Rpc {
    pub fn term(&self) -> u64 {
        match self {
            Self::ReadProbe { term, .. }
            | Self::ReadAck { term, .. }
            | Self::InstallSnapshot { term, .. }
            | Self::SnapshotAck { term, .. }
            | Self::RequestVote { term, .. }
            | Self::Vote { term, .. }
            | Self::AppendEntries { term, .. }
            | Self::AppendReply { term, .. } => *term,
        }
    }

    fn valid(&self) -> bool {
        let term = self.term();
        if term == 0 || term == u64::MAX {
            return false;
        }
        match self {
            Self::InstallSnapshot {
                header,
                offset,
                bytes,
                ..
            } => header.valid_chunk(term, *offset, bytes),
            Self::RequestVote {
                last_index,
                last_term,
                ..
            } => *last_term <= term && (*last_index == 0) == (*last_term == 0),
            Self::AppendEntries {
                prev_index,
                prev_term,
                entries,
                ..
            } => {
                *prev_term <= term
                    && (*prev_index == 0) == (*prev_term == 0)
                    && entries.len() <= MAX_BATCH
                    && prev_index
                        .checked_add(entries.len() as u64)
                        .is_some_and(|end| end < u64::MAX)
                    && valid_terms(*prev_term, entries, term)
            }
            Self::AppendReply {
                success,
                prev_index,
                index,
                ..
            } if *success => index
                .checked_sub(*prev_index)
                .is_some_and(|n| n <= MAX_BATCH as u64),
            _ => true,
        }
    }
}

// SplitMix64 is only used for scheduling, not for security-sensitive randomness.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut v = self.0;
        v = (v ^ (v >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        v = (v ^ (v >> 27)).wrapping_mul(0x94d049bb133111eb);
        v ^ (v >> 31)
    }
}

pub struct Raft {
    pub id: u64,
    pub stable: Stable,
    pub role: Role,
    pub leader_id: Option<u64>,
    pub match_index: BTreeMap<u64, u64>,
    pub next_index: BTreeMap<u64, u64>,
    peers: Vec<u64>,
    majority: usize,
    pull_replication: bool,
    votes: BTreeSet<u64>,
    responsive: BTreeSet<u64>,
    rng: Rng,
    countdown: u64,
    leader_ticks: u64,
    dirty: bool,
    receiving: Option<Staging>,
    // At most one chunk in flight per peer (apart from retries).
    offsets: BTreeMap<u64, u64>,
}

impl Raft {
    /// Membership is static and includes this replica. Invalid membership or
    /// persisted state is a startup error: never silently start an empty log.
    pub fn new(id: u64, members: Vec<u64>, stable: Stable, seed: u64) -> Self {
        Self::try_new(id, members, stable, seed).expect("invalid Raft startup state")
    }

    pub fn try_new(
        id: u64,
        mut members: Vec<u64>,
        stable: Stable,
        seed: u64,
    ) -> Result<Self, &'static str> {
        members.sort_unstable();
        if !members.contains(&id) || members.windows(2).any(|p| p[0] == p[1]) {
            return Err("membership must include self and contain unique voter IDs");
        }
        stable.validate(&members)?;
        let majority = members.len() / 2 + 1;
        members.retain(|p| *p != id);
        let mut raft = Self {
            id,
            stable,
            role: Role::Follower,
            leader_id: None,
            match_index: BTreeMap::new(),
            next_index: BTreeMap::new(),
            peers: members,
            majority,
            pull_replication: false,
            votes: BTreeSet::new(),
            responsive: BTreeSet::new(),
            rng: Rng(seed ^ id.wrapping_mul(0xa0761d6478bd642f)),
            countdown: 0,
            leader_ticks: 0,
            dirty: false,
            receiving: None,
            offsets: BTreeMap::new(),
        };
        raft.reset_timeout();
        Ok(raft)
    }

    pub fn take_dirty(&mut self) -> bool {
        std::mem::take(&mut self.dirty)
    }

    fn reset_timeout(&mut self) {
        self.countdown = 10 + self.rng.next() % 10;
    }

    /// The production driver supplies a tick every 50ms. Missing a tick only
    /// affects liveness: no read or write is authorized by a timing lease.
    pub fn tick(&mut self) -> Actions {
        if self.role == Role::Leader {
            self.leader_ticks += 1;
            if self.leader_ticks == QUORUM_WINDOW {
                if self.responsive.len() + 1 < self.majority {
                    self.follow(self.stable.current_term, None);
                    return vec![];
                }
                self.responsive.clear();
                self.leader_ticks = 0;
            }
            if self.leader_ticks % HEARTBEAT == 0 {
                return self.broadcast();
            }
        } else {
            self.countdown -= 1;
            if self.countdown == 0 {
                return self.campaign();
            }
        }
        vec![]
    }

    fn follow(&mut self, term: u64, leader: Option<u64>) {
        if term > self.stable.current_term || self.leader_id != leader {
            self.receiving = None;
        }
        self.offsets.clear();
        if term > self.stable.current_term {
            self.stable.current_term = term;
            self.stable.voted_for = None;
            self.dirty = true;
        }
        self.role = Role::Follower;
        self.leader_id = leader;
        self.votes.clear();
        self.match_index.clear();
        self.next_index.clear();
        self.responsive.clear();
        self.reset_timeout();
    }

    fn campaign(&mut self) -> Actions {
        self.reset_timeout();
        if self.stable.current_term >= u64::MAX - 1 || self.stable.last_index() >= u64::MAX - 1 {
            return vec![];
        }
        self.receiving = None;
        self.role = Role::Candidate;
        self.leader_id = None;
        self.stable.current_term += 1;
        self.stable.voted_for = Some(self.id);
        self.dirty = true;
        self.votes.clear();
        self.votes.insert(self.id);
        if self.majority == 1 {
            return self.elect();
        }
        let (last_term, last_index) = self.stable.tail();
        let vote = Rpc::RequestVote {
            term: self.stable.current_term,
            last_index,
            last_term,
        };
        self.peers.iter().map(|&id| (id, vote.clone())).collect()
    }

    fn elect(&mut self) -> Actions {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.leader_ticks = 0;
        self.responsive.clear();
        for &peer in &self.peers {
            self.match_index.insert(peer, 0);
            self.next_index.insert(peer, self.stable.last_index() + 1);
        }
        // Committing this current-term no-op commits the preceding prefix,
        // including any inherited entries for which replies were lost.
        self.append_local(Value::Null);
        self.broadcast()
    }

    fn append_local(&mut self, command: Value) -> u64 {
        self.stable.log.push(Entry {
            term: self.stable.current_term,
            command,
        });
        self.dirty = true;
        let index = self.stable.last_index();
        self.match_index.insert(self.id, index);
        if self.majority == 1 {
            self.stable.commit_index = index;
        }
        index
    }

    /// Returning an index is NOT a commit. The driver must await commitment
    /// and verify that the command at that index still matches its proposal.
    pub fn propose(&mut self, command: Value) -> Option<(u64, Actions)> {
        if self.role != Role::Leader || self.stable.last_index() >= u64::MAX - 1 {
            return None;
        }
        let index = self.append_local(command);
        Some((index, self.broadcast()))
    }

    /// Capture the commit fence before probing. The driver MUST use a fresh
    /// context in this term, count distinct authenticated members including
    /// self, check leadership/term on completion, and await application.
    pub fn start_read(&self, context: u64) -> Option<(u64, Actions)> {
        let term = self.stable.current_term;
        let index = self.stable.commit_index;
        if self.role != Role::Leader || self.stable.term_at(index) != Some(term) {
            return None;
        }
        Some((
            index,
            self.peers
                .iter()
                .map(|&id| (id, Rpc::ReadProbe { term, context }))
                .collect(),
        ))
    }

    /// Switch the driver to pull mode before its first tick. It then owns
    /// heartbeats and append/snapshot scheduling after every durability barrier.
    /// Votes, reads and follower replies still use normal Actions.
    pub fn enable_pull_replication(&mut self) {
        self.pull_replication = true;
    }

    fn broadcast(&self) -> Actions {
        if self.pull_replication {
            return vec![];
        }
        self.peers
            .iter()
            .map(|&peer| (peer, self.packet(peer)))
            .collect()
    }

    /// Build a speculative packet without moving confirmed peer progress.
    /// The caller must fence replies to the exact request and incarnation.
    pub fn replication_packet(&self, peer: u64, next: u64) -> Option<Rpc> {
        if self.role != Role::Leader
            || next < *self.next_index.get(&peer)?
            || next > self.stable.last_index() + 1
        {
            return None;
        }
        Some(self.packet_after(peer, next - 1))
    }

    fn packet(&self, peer: u64) -> Rpc {
        self.packet_after(peer, self.next_index[&peer] - 1)
    }

    fn packet_after(&self, peer: u64, prev_index: u64) -> Rpc {
        if prev_index < self.stable.base_index() {
            return self.snapshot_packet(peer);
        }
        let prev_term = self
            .stable
            .term_at(prev_index)
            .expect("next index after local log");
        let mut size = 0usize;
        let mut entries = Vec::new();
        let suffix = &self.stable.log[(prev_index - self.stable.base_index()) as usize..];
        for e in suffix.iter().take(MAX_BATCH) {
            // A single large command is indivisible: the transport must
            // cap proposals below its own frame budget, before replication.
            // Do not serialize a lone proposal just to estimate the size of
            // a batch that cannot be split. Transport still bounds the frame.
            if suffix.len() > 1 {
                size = size.saturating_add(serde_json::to_vec(e).map_or(usize::MAX, |v| v.len()));
            }
            if !entries.is_empty() && size > MAX_BATCH_BYTES {
                break;
            }
            entries.push(e.clone());
        }
        Rpc::AppendEntries {
            term: self.stable.current_term,
            prev_index,
            prev_term,
            entries,
            leader_commit: self.stable.commit_index,
        }
    }

    /// Input must have an authenticated sender identity supplied by the
    /// driver. As in Raft, peers are crash-faulty, not Byzantine.
    pub fn step(&mut self, from: u64, msg: Rpc) -> Actions {
        if self.peers.binary_search(&from).is_err() || !msg.valid() {
            return vec![];
        }
        let term = msg.term();
        if term > self.stable.current_term {
            self.follow(term, None);
        }
        let current = self.stable.current_term;
        match msg {
            Rpc::ReadProbe { context, .. } => {
                let accepted =
                    term == current && self.role == Role::Follower && self.leader_id == Some(from);
                if accepted {
                    self.reset_timeout();
                }
                vec![(
                    from,
                    Rpc::ReadAck {
                        term: current,
                        context,
                        accepted,
                    },
                )]
            }
            // Read rounds belong to the actor. A ReadAck is never a log match.
            Rpc::ReadAck { .. } => vec![],
            Rpc::InstallSnapshot {
                header,
                offset,
                bytes,
                ..
            } => {
                if term == current {
                    self.follow(term, Some(from));
                }
                let reply = self.receive_snapshot(term, header, offset, bytes);
                vec![(from, reply)]
            }
            Rpc::SnapshotAck {
                index,
                digest,
                offset,
                next,
                installed,
                ..
            } => {
                if term != current || self.role != Role::Leader {
                    return vec![];
                }
                self.snapshot_ack(from, index, digest, offset, next, installed)
            }
            Rpc::RequestVote {
                last_index,
                last_term,
                ..
            } => {
                let granted = term == current
                    && (self.stable.voted_for.is_none() || self.stable.voted_for == Some(from))
                    && (last_term, last_index) >= self.stable.tail();
                if granted {
                    self.reset_timeout();
                    if self.stable.voted_for != Some(from) {
                        self.stable.voted_for = Some(from);
                        self.dirty = true;
                    }
                }
                vec![(
                    from,
                    Rpc::Vote {
                        term: current,
                        granted,
                    },
                )]
            }
            Rpc::Vote { granted, .. } => {
                if term == current && granted && self.role == Role::Candidate {
                    self.votes.insert(from);
                    if self.votes.len() >= self.majority {
                        return self.elect();
                    }
                }
                vec![]
            }
            Rpc::AppendEntries {
                prev_index,
                prev_term,
                entries,
                leader_commit,
                ..
            } => {
                let (success, index) = if term == current {
                    self.follow(term, Some(from));
                    self.receive(prev_index, prev_term, entries, leader_commit)
                } else {
                    (false, self.stable.last_index() + 1)
                };
                vec![(
                    from,
                    Rpc::AppendReply {
                        term: current,
                        prev_index,
                        success,
                        index,
                    },
                )]
            }
            Rpc::AppendReply {
                prev_index,
                success,
                index,
                ..
            } => {
                if self.role != Role::Leader || term != current {
                    return vec![];
                }
                self.accept_reply(from, prev_index, success, index)
            }
        }
    }

    fn receive(
        &mut self,
        prev: u64,
        prev_term: u64,
        entries: Vec<Entry>,
        commit: u64,
    ) -> (bool, u64) {
        let base = self.stable.base_index();
        if prev < base {
            // We cannot verify a compacted prefix. Ask the leader to probe
            // the retained boundary; this is *not* an acknowledgment.
            return (false, base + 1);
        }
        match self.stable.term_at(prev) {
            None => return (false, self.stable.last_index() + 1),
            Some(term) if term != prev_term => {
                // Jump back over the conflicting term rather than one entry.
                let start = self.stable.log.partition_point(|entry| entry.term < term);
                return (false, base + start as u64 + 1);
            }
            _ => {}
        }
        let matched = prev + entries.len() as u64;
        for (i, incoming) in entries.iter().enumerate() {
            let at = (prev - base) as usize + i;
            if let Some(local) = self.stable.log.get(at) {
                if local == incoming {
                    continue;
                }
                if local.term == incoming.term || base + (at as u64) < self.stable.commit_index {
                    // Same (term,index) with different payloads violates log
                    // matching. Never overwrite it or any committed entry.
                    return (false, base + at as u64 + 1);
                }
            }
            self.stable.log.truncate(at);
            self.stable.log.extend(entries.into_iter().skip(i));
            self.dirty = true;
            break;
        }
        // A delayed heartbeat must not commit an unverified local suffix.
        let safe = commit.min(matched);
        if safe > self.stable.commit_index {
            self.stable.commit_index = safe;
            self.dirty = true;
        }
        (true, matched)
    }

    fn accept_reply(&mut self, peer: u64, prev: u64, success: bool, index: u64) -> Actions {
        let matched = self.match_index[&peer];
        let next = self.next_index[&peer];
        self.responsive.insert(peer);
        if !success {
            // Ignore rejections for old probes; never go behind a known
            // match, including when a duplicate RPC arrives out of order.
            if prev != next - 1 {
                return vec![];
            }
            let probe = if index > next && index <= self.stable.last_index() + 1 {
                // A follower may have compacted beyond a known match
                // after acknowledging it. Advance the probe only: this
                // is no proof of replication and never advances match.
                index
            } else if prev <= matched {
                return vec![];
            } else {
                index.clamp(matched + 1, prev)
            };
            self.next_index.insert(peer, probe);
            if self.pull_replication {
                return vec![];
            }
            return vec![(peer, self.packet(peer))];
        }
        if index <= matched || index > self.stable.last_index() {
            return vec![];
        }
        if index >= self.stable.base_index() {
            self.offsets.remove(&peer);
        }
        self.match_index.insert(peer, index);
        self.next_index.insert(peer, index + 1);
        let mut positions = self.match_index.values().copied().collect::<Vec<_>>();
        let rank = positions.len() - self.majority;
        let quorum = *positions.select_nth_unstable(rank).1;
        // Never infer commitment for an earlier term solely by counting
        // copies. It becomes committed with a later/current-term entry.
        if quorum > self.stable.commit_index
            && self.stable.term_at(quorum) == Some(self.stable.current_term)
        {
            self.stable.commit_index = quorum;
            self.dirty = true;
            return self.broadcast();
        }
        if !self.pull_replication && index < self.stable.last_index() {
            return vec![(peer, self.packet(peer))];
        }
        vec![]
    }
}
