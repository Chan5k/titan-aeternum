//! Optional, homogeneous-cluster streaming transport. Existing authenticated
//! NDJSON frames; append and snapshot replies travel on the request socket.
//! No anonymous or independently dialled reply can satisfy a stream ticket.
//! A socket EOF, dropped answer or invalid response retires the whole stream:
//! there is NEVER a gap in its request/reply FIFO. The driver's fault shim may
//! reorder completed replies, so the actor validates their identities again.
use super::*;
use std::collections::VecDeque;
use titan::raft::{Raft, Role};
use tokio::task::JoinHandle;

#[cfg(test)]
mod tests;

const DEPTH: usize = 4;
const BYTE_LIMIT: usize = 3 * 1024 * 1024;
const HEARTBEAT: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_millis(850);

pub(in crate::node) enum Route {
    Legacy,
    Request(oneshot::Sender<Rpc>),
    Response(Ticket),
}

// The request ID need not travel on the wire. The authenticated reader binds
// each reply to the corresponding write on its own socket before scheduling it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::node) struct Ticket {
    peer: u64,
    generation: u64,
    term: u64,
    request: u64,
}

#[derive(Clone, Copy)]
enum Expected {
    Append {
        prev: u64,
        prior_term: u64,
        end: u64,
    },
    Snapshot {
        index: u64,
        digest: [u8; 32],
        offset: u64,
        size: u64,
    },
}

impl Expected {
    fn accepts(self, raft: &Raft, rpc: &Rpc) -> bool {
        let term = raft.stable.current_term;
        if rpc.term() < term || rpc.term() == u64::MAX {
            return false;
        }
        match (self, rpc) {
            (
                Self::Append {
                    prev,
                    prior_term,
                    end,
                },
                Rpc::AppendReply {
                    prev_index,
                    success,
                    index,
                    ..
                },
            ) => {
                *prev_index == prev
                    && raft.stable.term_at(prev) == Some(prior_term)
                    && end <= raft.stable.last_index()
                    && (!*success || (rpc.term() == term && *index == end))
            }
            (
                Self::Snapshot {
                    index,
                    digest,
                    offset,
                    size,
                },
                Rpc::SnapshotAck {
                    index: at,
                    digest: hash,
                    offset: pos,
                    next,
                    installed,
                    ..
                },
            ) => {
                index == *at
                    && digest == *hash
                    && offset == *pos
                    && raft.stable.snapshot.as_ref().is_some_and(|s| {
                        s.index == index && s.digest == digest && s.data.len() as u64 == size
                    })
                    && if *installed {
                        rpc.term() == term && *next == size
                    } else {
                        *next < size
                    }
            }
            _ => false,
        }
    }
}

struct Pending {
    id: Ticket,
    expect: Expected,
    bytes: usize,
    sent: Instant,
}

struct Window {
    peer: u64,
    epoch: Option<(u64, u64)>, // term, compacted base
    generation: u64,
    serial: u64,
    byte_blocked: bool,
    last_send: Option<Instant>,
    advertised: Option<u64>,
    pending: VecDeque<Pending>,
    bytes: usize,
}

enum Outcome {
    Ignore,
    Invalid,
    Accepted,
    Backtrack,
}

impl Window {
    fn new(peer: u64) -> Self {
        Self {
            peer,
            epoch: None,
            generation: 0,
            serial: 0,
            byte_blocked: false,
            last_send: None,
            advertised: None,
            pending: VecDeque::with_capacity(DEPTH),
            bytes: 0,
        }
    }

    fn valid(&self, raft: &Raft) -> bool {
        raft.role == Role::Leader
            && self.epoch == Some((raft.stable.current_term, raft.stable.base_index()))
    }

    fn reset(&mut self) {
        self.epoch = None;
        self.byte_blocked = false;
        self.last_send = None;
        self.advertised = None;
        self.pending.clear();
        self.bytes = 0;
    }

    fn begin(&mut self, raft: &Raft) -> io::Result<()> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| crate::invalid("Raft stream generation exhausted"))?;
        self.epoch = Some((raft.stable.current_term, raft.stable.base_index()));
        Ok(())
    }

    fn candidate(&self, raft: &Raft, now: Instant) -> Option<Rpc> {
        if !self.valid(raft) || self.pending.len() >= DEPTH || self.byte_blocked {
            return None;
        }
        let next = match self.pending.back().map(|p| p.expect) {
            Some(Expected::Append { end, .. }) => end + 1,
            Some(Expected::Snapshot { .. }) => return None, // single chunk, never speculate over it
            None => *raft.next_index.get(&self.peer)?,
        };
        // Propagate an advanced commit fence promptly, but do not spin on
        // empty replies. A heartbeat may be followed by actual entries.
        if next > raft.stable.last_index()
            && (!self.pending.is_empty()
                || (self.advertised == Some(raft.stable.commit_index)
                    && self
                        .last_send
                        .is_some_and(|t| now.duration_since(t) < HEARTBEAT)))
        {
            return None;
        }
        raft.replication_packet(self.peer, next)
    }

    fn track(&mut self, packet: &Rpc, bytes: usize, now: Instant) -> io::Result<Option<Ticket>> {
        if bytes > BYTE_LIMIT - self.bytes {
            self.byte_blocked = true;
            return Ok(None);
        }
        if self.pending.len() >= DEPTH {
            return Ok(None);
        }
        let expect = match packet {
            Rpc::AppendEntries {
                prev_index,
                prev_term,
                entries,
                leader_commit,
                ..
            } => {
                self.advertised = Some(*leader_commit);
                Expected::Append {
                    prev: *prev_index,
                    prior_term: *prev_term,
                    end: *prev_index + entries.len() as u64,
                }
            }
            Rpc::InstallSnapshot { header, offset, .. } => Expected::Snapshot {
                index: header.index,
                digest: header.digest,
                offset: *offset,
                size: header.size,
            },
            _ => return Err(crate::invalid("unexpected outbound replication operation")),
        };
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or_else(|| crate::invalid("Raft stream request counter exhausted"))?;
        let id = Ticket {
            peer: self.peer,
            generation: self.generation,
            term: packet.term(),
            request: self.serial,
        };
        self.pending.push_back(Pending {
            id,
            expect,
            bytes,
            sent: now,
        });
        self.last_send = Some(now);
        self.bytes += bytes;
        Ok(Some(id))
    }

    fn complete(&mut self, raft: &Raft, ticket: Ticket, rpc: &Rpc) -> Outcome {
        if !self.valid(raft) {
            return Outcome::Ignore;
        }
        let Some(pos) = self.pending.iter().position(|p| p.id == ticket) else {
            return Outcome::Ignore;
        };
        if !self.pending[pos].expect.accepts(raft, rpc) {
            return Outcome::Invalid;
        }
        if matches!(rpc, Rpc::AppendReply { success: false, .. }) {
            // The core alone validates conflict hints against its confirmed
            // next_index. Rejecting a speculative later batch merely retries.
            return Outcome::Backtrack;
        }
        // A successful later append establishes its predecessor too. Retire
        // earlier tickets without counting them again as distinct responses.
        self.byte_blocked = false;
        for p in self.pending.drain(..=pos) {
            self.bytes -= p.bytes;
        }
        Outcome::Accepted
    }
}

struct Frame {
    ticket: Ticket,
    bytes: Vec<u8>,
}

struct Session {
    queue: mpsc::Sender<Frame>,
    worker: JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub(super) struct Pipeline {
    window: Window,
    session: Option<Session>,
    attempts: u64,
    connections: Arc<AtomicU64>,
    retries: u64,
    backoff_ms: u64,
    retry_at: Option<Instant>,
    stale: u64,
    invalid: u64,
    conflicts: u64,
    max_depth: usize,
    max_bytes: usize,
    depth_sum: u64,
    tx_bytes: Arc<AtomicU64>,
    rx_bytes: Arc<AtomicU64>,
    written: Arc<AtomicU64>,
}

impl Pipeline {
    pub(super) fn new(peer: u64) -> Self {
        Self {
            window: Window::new(peer),
            session: None,
            attempts: 0,
            connections: Default::default(),
            retries: 0,
            backoff_ms: 0,
            retry_at: None,
            stale: 0,
            invalid: 0,
            conflicts: 0,
            max_depth: 0,
            max_bytes: 0,
            depth_sum: 0,
            tx_bytes: Default::default(),
            rx_bytes: Default::default(),
            written: Default::default(),
        }
    }

    pub(super) fn status(&self) -> Value {
        let w = &self.window;
        json!({
            "generation": w.generation, "active_term": w.epoch.map(|e|e.0),
            "in_flight": w.pending.len(), "in_flight_bytes": w.bytes,
            "depth_limit": DEPTH, "byte_limit": BYTE_LIMIT,
            "peak_depth": self.max_depth, "peak_bytes": self.max_bytes,
            "queued": self.attempts, "dispatch_depth_sum": self.depth_sum,
            "frames_written": self.written.load(Relaxed),
            "tx_frame_bytes": self.tx_bytes.load(Relaxed), "rx_frame_bytes": self.rx_bytes.load(Relaxed),
            "connections": self.connections.load(Relaxed),
            "backoff_ms": self.backoff_ms, "retries": self.retries, "stale": self.stale, "invalid": self.invalid, "conflicts": self.conflicts
        })
    }

    pub(super) fn disconnect(&mut self) {
        self.window.reset();
        self.session = None;
        self.retry_at = None;
        self.backoff_ms = 0;
    }

    fn retry(&mut self) {
        // A disconnected peer must not trigger a TCP/TLS dial per proposal.
        let delay = (self.backoff_ms * 2).clamp(10, 200);
        self.retries += 1;
        self.disconnect();
        self.backoff_ms = delay;
        self.retry_at = Some(Instant::now() + Duration::from_millis(delay));
    }

    fn start(&mut self, network: Arc<Network>, addr: Arc<str>, delay: u64) {
        let (queue, mut outgoing) = mpsc::channel::<Frame>(DEPTH);
        let peer = self.window.peer;
        let connections = self.connections.clone();
        let tx_bytes = self.tx_bytes.clone();
        let rx_bytes = self.rx_bytes.clone();
        let written = self.written.clone();
        let worker = tokio::spawn(async move {
            let session = async {
                let stream = timeout(DEADLINE, network.connect(&addr)).await??;
                connections.fetch_add(1, Relaxed);
                let (read, mut write) = tokio::io::split(stream);
                let mut reader = BufReader::new(read);
                let (tickets, mut waiting) = mpsc::channel::<Ticket>(DEPTH);
                let sender = async {
                    while let Some(frame) = outgoing.recv().await {
                        if delay != 0 {
                            sleep(Duration::from_millis(delay)).await;
                        }
                        timeout(DEADLINE, write.write_all(&frame.bytes)).await??;
                        let n = frame.bytes.len() as u64;
                        network.counters.tx.fetch_add(n, Relaxed);
                        network.counters.replication_tx.fetch_add(n, Relaxed);
                        tx_bytes.fetch_add(n, Relaxed);
                        written.fetch_add(1, Relaxed);
                        tickets
                            .try_send(frame.ticket)
                            .map_err(|_| io::Error::other("stream response backlog"))?;
                    }
                    Ok::<(), io::Error>(())
                };
                let receiver = async {
                    while let Some(ticket) = waiting.recv().await {
                        let rpc = timeout(
                            DEADLINE,
                            network.read_peer(&mut reader, Identity::Voter(peer), peer),
                        )
                        .await??;
                        rx_bytes.fetch_add(rpc.1, Relaxed);
                        network
                            .inbox
                            .try_send(Inbound::Stream {
                                from: peer,
                                generation: None,
                                rpc: rpc.0,
                                route: Route::Response(ticket),
                            })
                            .map_err(|_| io::Error::other("stream receive queue full"))?;
                    }
                    Ok::<(), io::Error>(())
                };
                tokio::try_join!(sender, receiver)?;
                Ok::<(), io::Error>(())
            };
            if session.await.is_err() {
                network.counters.failures.fetch_add(1, Relaxed);
            }
        });
        self.session = Some(Session { queue, worker });
    }
}

impl Link {
    pub(in crate::node) fn pump(&mut self, raft: &Raft) -> io::Result<()> {
        let Some(p) = self.pipeline.as_mut() else {
            return Ok(());
        };
        let now = Instant::now();
        if raft.role != Role::Leader {
            p.disconnect();
            return Ok(());
        }
        if p.window.epoch.is_some() && !p.window.valid(raft) {
            p.disconnect();
        } else if p.session.as_ref().is_some_and(|s| s.worker.is_finished())
            || p.window
                .pending
                .front()
                .is_some_and(|f| now.duration_since(f.sent) >= DEADLINE)
        {
            p.retry();
        }
        if self.outgoing.blocked || p.retry_at.is_some_and(|t| t > now) {
            return Ok(());
        }
        if p.window.epoch.is_none() {
            p.window.begin(raft)?;
        }
        while let Some(rpc) = p.window.candidate(raft, now) {
            if self.outgoing.drop_packet() {
                p.retry();
                self.dropped += 1;
                return Ok(());
            }
            let bytes = self.network.encode(&rpc)?;
            let Some(ticket) = p.window.track(&rpc, bytes.len(), now)? else {
                break;
            };
            if p.session.is_none() {
                p.start(
                    self.network.clone(),
                    self.endpoint.clone(),
                    self.outgoing.delay_ms,
                );
            }
            if p.session
                .as_ref()
                .unwrap()
                .queue
                .try_send(Frame { ticket, bytes })
                .is_err()
            {
                p.retry();
                self.dropped += 1;
                return Ok(());
            }
            p.attempts += 1;
            p.max_depth = p.max_depth.max(p.window.pending.len());
            p.max_bytes = p.max_bytes.max(p.window.bytes);
            p.depth_sum = p.depth_sum.saturating_add(p.window.pending.len() as u64);
        }
        Ok(())
    }

    pub(in crate::node) fn complete(&mut self, raft: &Raft, ticket: Ticket, rpc: &Rpc) -> bool {
        let Some(p) = self.pipeline.as_mut() else {
            return false;
        };
        if p.session.as_ref().is_none_or(|s| s.worker.is_finished()) {
            p.stale += 1;
            return false;
        }
        match p.window.complete(raft, ticket, rpc) {
            Outcome::Ignore => {
                p.stale += 1;
                false
            }
            Outcome::Invalid => {
                p.invalid += 1;
                p.retry();
                false
            }
            Outcome::Backtrack => {
                p.conflicts += 1;
                p.retry();
                true
            }
            Outcome::Accepted => {
                if matches!(rpc, Rpc::SnapshotAck { installed:false, next, offset, .. } if next <= offset)
                {
                    // A staging refusal or a reset must not induce a busy loop.
                    p.retry();
                } else {
                    p.backoff_ms = 0;
                    p.retry_at = None;
                }
                true
            }
        }
    }

    pub(in crate::node) fn reply_stream(&mut self, tx: oneshot::Sender<Rpc>, rpc: Rpc) {
        if self.outgoing.drop_packet() {
            self.dropped += 1;
            return;
        }
        let delay = self.outgoing.delay_ms;
        if delay == 0 {
            let _ = tx.send(rpc);
            return;
        }
        let Ok(ticket) = self.capacity.clone().try_acquire_owned() else {
            self.dropped += 1;
            return;
        };
        let generation = self.generation.clone();
        let epoch = generation.load(Relaxed);
        tokio::spawn(async move {
            let _ticket = ticket;
            sleep(Duration::from_millis(delay)).await;
            if epoch == generation.load(Relaxed) {
                let _ = tx.send(rpc);
            }
        });
    }
}

impl Network {
    async fn read_peer<R: tokio::io::AsyncRead + Unpin>(
        &self,
        reader: &mut BufReader<R>,
        identity: Identity,
        expected: u64,
    ) -> io::Result<(Rpc, u64)> {
        let bytes = protocol::read_line(reader).await?;
        let n = bytes.len() as u64 + 1;
        self.counters.rx.fetch_add(n, Relaxed);
        if let Ok(Command::Raft(id, rpc)) =
            protocol::decode_authenticated(&bytes, &self.keys, identity)
        {
            if id == expected {
                return Ok((rpc, n));
            }
        }
        self.counters.rejected.fetch_add(1, Relaxed);
        Err(crate::invalid("invalid peer stream frame"))
    }

    pub(super) async fn serve_stream(
        &self,
        mut reader: BufReader<&mut dyn Socket>,
        identity: Identity,
        from: u64,
        mut rpc: Rpc,
    ) {
        // At most one unanswered frame per accepted connection inside the
        // actor. TCP buffers absorb a bounded send window; no unbounded queue.
        loop {
            if !matches!(rpc, Rpc::AppendEntries { .. } | Rpc::InstallSnapshot { .. }) {
                self.counters.rejected.fetch_add(1, Relaxed);
                return;
            }
            let (tx, rx) = oneshot::channel();
            if self
                .inbox
                .try_send(Inbound::Stream {
                    from,
                    rpc,
                    generation: None,
                    route: Route::Request(tx),
                })
                .is_err()
            {
                self.counters.failures.fetch_add(1, Relaxed);
                return;
            }
            let Ok(Ok(reply)) = timeout(Duration::from_secs(3), rx).await else {
                return;
            };
            let Ok(bytes) = self.encode(&reply) else {
                return;
            };
            if !matches!(
                timeout(DEADLINE, reader.get_mut().write_all(&bytes)).await,
                Ok(Ok(()))
            ) {
                self.counters.failures.fetch_add(1, Relaxed);
                return;
            }
            self.counters.tx.fetch_add(bytes.len() as u64, Relaxed);
            self.counters
                .replication_tx
                .fetch_add(bytes.len() as u64, Relaxed);
            let Ok(Ok((next, _))) = timeout(
                Duration::from_secs(3),
                self.read_peer(&mut reader, identity, from),
            )
            .await
            else {
                return;
            };
            rpc = next;
        }
    }
}
