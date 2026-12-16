//! Network I/O is outside the consensus actor. A disconnected peer consumes only
//! its own bounded number of in-flight sends. Lost RPCs are retried by Raft.
mod pipeline;
pub(super) use pipeline::Route;
use pipeline::Pipeline;
use super::{Envelope, Inbound};
use crate::protocol::{self, error, ok, Command, Credentials, Direction, INPUT_LIMIT};
use crate::security::{Identity, Socket};
use serde::Serialize;
use serde_json::{json, Value};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use titan::raft::{simulation, Rpc};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{lookup_host, TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio::time::{sleep, timeout};

pub type Inbox = mpsc::Sender<Inbound>;

#[derive(Default)]
pub struct Counters {
    pub handshake_errors: AtomicU64,
    pub rx: AtomicU64,
    pub tx: AtomicU64,
    pub replication_tx: AtomicU64,
    pub failures: AtomicU64,
    pub rejected: AtomicU64,
    pub incomplete: AtomicU64,
    pub requests: AtomicU64,
}

pub struct Network {
    keys: Credentials,
    pub(super) pipeline: bool,
    pub counters: Counters,
    inbox: Inbox,
    id: u64,
    internal: bool,
    budget: Mutex<(Instant, usize)>,
    simulation: Arc<Semaphore>,
    delayed: Arc<Semaphore>,
}

impl Network {
    pub fn new(keys: Credentials, inbox: Inbox, id: u64, internal: bool) -> Self {
        Self {
            keys,
            pipeline: false,
            inbox,
            id,
            internal,
            counters: Counters::default(),
            budget: Mutex::new((Instant::now(), 0)),
            simulation: Arc::new(Semaphore::new(1)),
            delayed: Arc::new(Semaphore::new(16)),
        }
    }

    fn admit(&self) -> bool {
        let Ok(mut budget) = self.budget.lock() else {
            return false;
        };
        if budget.0.elapsed() >= Duration::from_secs(1) {
            *budget = (Instant::now(), 0);
        }
        budget.1 += 1;
        budget.1 <= 2_000
    }

    pub fn security_status(&self) -> Value {
        let mut status = self.keys.status();
        status["handshake_errors"] = self.counters.handshake_errors.load(Relaxed).into();
        status
    }

    async fn dispatch(&self, stream: &mut dyn Socket, identity:Identity) -> Option<Value> {
        let mut reader = BufReader::new(stream);
        let bytes = match timeout(
            Duration::from_secs(3),
            protocol::read_line(&mut reader),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            _ => {
                self.counters.incomplete.fetch_add(1, Relaxed);
                return Some(error(
                    "BAD_FRAME",
                    "Expected one newline-terminated JSON request within 3s (max 2 MiB)",
                ));
            }
        };
        self.counters
            .rx
            .fetch_add((bytes.len() + 1) as u64, Relaxed);
        let command = match protocol::decode_authenticated(&bytes, &self.keys, identity) {
            Ok(command) => command,
            Err(e) => {
                self.counters.rejected.fetch_add(1, Relaxed);
                return Some(e);
            }
        };
        if let Command::Raft(from, rpc) = command {
            if self.pipeline {
                match rpc {
                    Rpc::AppendEntries { .. } | Rpc::InstallSnapshot { .. } => {
                        self.serve_stream(reader, identity, from, rpc).await;
                        return None;
                    }
                    Rpc::AppendReply { .. } | Rpc::SnapshotAck { .. } => {
                        // Never let an uncorrelated one-way reply bypass stream fencing.
                        self.counters.rejected.fetch_add(1, Relaxed);
                        return None;
                    }
                    _ => {}
                }
            }
            // Legacy RPC replies are independent authenticated, one-way peer messages.
            // No TCP-level ACK is interpreted as a durable vote or replication.
            if self
                .inbox
                .try_send(Inbound::Peer {
                    from,
                    rpc,
                    generation: None,
                })
                .is_err()
            {
                self.counters.failures.fetch_add(1, Relaxed);
            }
            return None;
        }
        self.counters.requests.fetch_add(1, Relaxed);
        if !self.admit() {
            self.counters.rejected.fetch_add(1, Relaxed);
            return Some(error("RATE_LIMIT", "Node request limit reached"));
        }
        if let Command::Replay(seed) = command {
            let Ok(ticket) = self.simulation.clone().try_acquire_owned() else {
                return Some(error("BUSY", "A replay is already in progress"));
            };
            let job = tokio::task::spawn_blocking(move || {
                let _ticket = ticket;
                match simulation::replay(seed) {
                    Ok(events) => ok(events),
                    Err(e) => error("REPLAY_FAILURE", &e),
                }
            });
            return Some(
                job.await
                    .unwrap_or_else(|_| error("REPLAY_FAILURE", "Simulation worker failed")),
            );
        }
        let (reply, result) = oneshot::channel();
        let envelope = Envelope {
            command,
            reply,
            received: Instant::now(),
        };
        if self.inbox.try_send(Inbound::Client(envelope)).is_err() {
            return Some(error("BUSY", "Node queue is full"));
        }
        Some(match timeout(Duration::from_secs(8), result).await {
            Ok(Ok(value)) => value,
            _ => error(
                "TIMEOUT",
                "Outcome unknown. Retry with exactly the same request_id and SQL.",
            ),
        })
    }

    async fn connection(&self, stream: TcpStream) {
        let _ = stream.set_nodelay(true);
        let Ok(Ok((mut stream, identity))) = timeout(Duration::from_secs(3),self.keys.transport.accept(stream)).await else {
            self.counters.handshake_errors.fetch_add(1,Relaxed);
            return;
        };
        if let Some(result) = self.dispatch(&mut *stream,identity).await {
            let body = protocol::response(result);
            let write = async {
                stream.write_all(&body).await?;
                stream.shutdown().await
            };
            if let Ok(Ok(())) = timeout(Duration::from_secs(4), write).await {
                self.counters.tx.fetch_add(body.len() as u64, Relaxed);
            }
        }
    }

    pub async fn listen(self: Arc<Self>, listener: TcpListener) -> io::Result<()> {
        let limit = Arc::new(Semaphore::new(96));
        loop {
            let (stream, _) = listener.accept().await?;
            let Ok(ticket) = limit.clone().try_acquire_owned() else {
                self.counters.rejected.fetch_add(1, Relaxed);
                continue;
            };
            let network = self.clone();
            tokio::spawn(async move {
                let _ticket = ticket;
                network.connection(stream).await;
            });
        }
    }

    fn encode(&self, rpc: &Rpc) -> io::Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Frame<'a> {
            token: &'a str,
            r#type: &'static str,
            from: u64,
            rpc: &'a Rpc,
        }
        let frame = Frame {
            token: &self.keys.peer,
            r#type: "raft",
            from: self.id,
            rpc,
        };
        let mut bytes = serde_json::to_vec(&frame)?;
        if bytes.len() > INPUT_LIMIT {
            return Err(crate::invalid(
                "outgoing Raft frame exceeds transport limit",
            ));
        }
        bytes.push(b'\n');
        Ok(bytes)
    }

    async fn connect(&self, addr: &str) -> io::Result<Box<dyn Socket>> {
        let socket: SocketAddr = lookup_host(addr)
            .await?
            .find(|a| crate::allowed(a.ip(), self.internal))
            .ok_or_else(|| crate::invalid("Peer did not resolve to an approved endpoint"))?;
        let tcp = TcpStream::connect(socket).await?;
        tcp.set_nodelay(true)?;
        self.keys.transport.connect(addr, tcp).await
    }

    async fn deliver(&self, addr: &str, rpc: &Rpc) -> io::Result<()> {
        let bytes = self.encode(rpc)?;
        let mut stream = self.connect(addr).await?;
        stream.write_all(&bytes).await?;
        stream.shutdown().await?;
        self.counters.tx.fetch_add(bytes.len() as u64, Relaxed);
        if matches!(rpc, Rpc::AppendEntries { .. } | Rpc::AppendReply { .. }
            | Rpc::InstallSnapshot { .. } | Rpc::SnapshotAck { .. })
        {
            self.counters.replication_tx.fetch_add(bytes.len() as u64, Relaxed);
        }
        Ok(())
    }
}

#[derive(Default, Copy, Clone, Serialize)]
struct Fault {
    blocked: bool,
    delay_ms: u64,
    drop_pct: u8,
}

impl Fault {
    fn drop_packet(self) -> bool {
        self.blocked || (self.drop_pct > 0 && rand::random::<u32>() % 100 < self.drop_pct as u32)
    }
}

pub struct Link {
    endpoint: Arc<str>,
    pipeline: Option<Pipeline>,
    incoming: Fault,
    outgoing: Fault,
    generation: Arc<AtomicU64>,
    network: Arc<Network>,
    capacity: Arc<Semaphore>,
    last_seen_ms: Option<u64>,
    received: u64,
    dropped: u64,
}

impl Link {
    pub fn new(peer: u64, addr: String, network: Arc<Network>) -> Self {
        Self {
            endpoint: addr.into(),
            pipeline: network.pipeline.then(|| Pipeline::new(peer)),
            network,
            incoming: Fault::default(),
            outgoing: Fault::default(),
            generation: Arc::new(AtomicU64::new(0)),
            capacity: Arc::new(Semaphore::new(4)),
            last_seen_ms: None,
            received: 0,
            dropped: 0,
        }
    }

    pub fn change(&mut self, direction: Direction, blocked: bool, delay_ms: u64, drop_pct: u8) {
        let fault = Fault {
            blocked,
            delay_ms,
            drop_pct,
        };
        if direction != Direction::Out {
            self.incoming = fault;
        }
        if direction != Direction::In {
            self.outgoing = fault;
        }
        self.generation.fetch_add(1, Relaxed);
        if let Some(p) = self.pipeline.as_mut() {
            p.disconnect();
        }
    }

    pub fn status(&self, id: u64, matched: Option<&u64>) -> Value {
        json!({
            "id":id, "addr":self.endpoint, "blocked":self.incoming.blocked || self.outgoing.blocked,
            "in_blocked":self.incoming.blocked,"out_blocked":self.outgoing.blocked,
            "incoming":self.incoming, "outgoing":self.outgoing, "match_index":matched,
            "pipeline":self.pipeline.as_ref().map(Pipeline::status),
            "last_seen_ms":self.last_seen_ms, "received":self.received, "dropped":self.dropped,
        })
    }

    pub(super) fn accept(&mut self, from: u64, rpc: Rpc, generation: Option<u64>, route: Route) -> Option<(Rpc, Route)> {
        let epoch = self.generation.load(Relaxed);
        if generation.is_some_and(|g| g != epoch)
            || generation.is_none() && self.incoming.drop_packet()
        {
            self.dropped += 1;
            return None;
        }
        if generation.is_none() && self.incoming.delay_ms > 0 {
            let Ok(ticket) = self.network.delayed.clone().try_acquire_owned() else {
                self.dropped += 1;
                return None;
            };
            let delay = self.incoming.delay_ms;
            let tx = self.network.inbox.clone();
            tokio::spawn(async move {
                let _ticket = ticket;
                sleep(Duration::from_millis(delay)).await;
                let _ = tx.try_send(Inbound::Stream {
                    from,
                    rpc,
                    route,
                    generation: Some(epoch),
                });
            });
            return None;
        }
        self.received += 1;
        self.last_seen_ms = Some(super::now_ms());
        Some((rpc, route))
    }

    pub fn send(&mut self, rpc: Rpc) {
        if self.outgoing.drop_packet() {
            self.dropped += 1;
            return;
        }
        let Ok(ticket) = self.capacity.clone().try_acquire_owned() else {
            self.dropped += 1;
            return;
        };
        let addr = self.endpoint.clone();
        let network = self.network.clone();
        let delay = self.outgoing.delay_ms;
        let generation = self.generation.clone();
        let epoch = generation.load(Relaxed);
        tokio::spawn(async move {
            let _ticket = ticket;
            if delay > 0 {
                sleep(Duration::from_millis(delay)).await;
            }
            if epoch != generation.load(Relaxed) {
                return;
            }
            if !matches!(
                timeout(Duration::from_millis(450), network.deliver(&addr, &rpc)).await,
                Ok(Ok(()))
            ) {
                network.counters.failures.fetch_add(1, Relaxed);
            }
        });
    }
}
