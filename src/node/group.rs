//! Single-voter serving path. Never waits for a new client after mutating
//! Raft. Votes, probes, reads and maintenance are FIFO boundaries. The same
//! flush, waiter matching, SQL error mapping and timeout protocol are used.
use super::{Command, Engine, Envelope, Inbound, Node, Pending, Role};
use crate::invalid;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io;
use std::ops::{Deref, DerefMut};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub(super) struct EngineSlot(Option<Engine>);
impl EngineSlot {
    pub(super) fn new(engine: Engine) -> Self {
        Self(Some(engine))
    }
}
impl Deref for EngineSlot {
    type Target = Engine;
    fn deref(&self) -> &Engine {
        self.0.as_ref().expect("group failure requires recovery")
    }
}
impl DerefMut for EngineSlot {
    fn deref_mut(&mut self) -> &mut Engine {
        self.0.as_mut().expect("group failure requires recovery")
    }
}

struct PendingGroup {
    first: u64,
    count: usize,
    journal_sequence: u64,
    journal_bytes: u64,
}

#[derive(Default, Serialize)]
pub(super) struct Batches {
    max_commands: usize,
    max_wait_us: usize,
    input_bytes: usize,
    frame_bytes: usize,
    #[serde(skip)]
    pending: Option<PendingGroup>,
    // Completed, actually grouped runs only. Singles use ordinary metrics.
    singletons: u64,
    commands: u64,
    sizes: BTreeMap<usize, u64>,
    journal_frames: u64,
    engine_frames: u64,
    journal_wal_bytes: u64,
    engine_wal_bytes: u64,
    queue_ns: u128,
    max_queue_ns: u128,
    last_index: Option<u64>,
    last_journal_sequence: Option<u64>,
    last_engine_sequence: Option<u64>,
}

impl Batches {
    pub(super) fn load(voters: usize) -> io::Result<Self> {
        Self::parse(voters, |key| match std::env::var(key) {
            Ok(raw) => Ok(Some(raw)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(invalid(&format!("invalid {key}"))),
        })
    }

    fn parse(voters: usize, read: impl Fn(&str) -> io::Result<Option<String>>) -> io::Result<Self> {
        let n = |name: &str, default, min, max| -> io::Result<usize> {
            let key = format!("TITAN_GROUP_{name}");
            let Some(v) = read(&key)? else {
                return Ok(default);
            };
            if v.bytes().all(|c| c.is_ascii_digit()) {
                if let Ok(value) = v.parse::<usize>() {
                    if (min..=max).contains(&value) {
                        return Ok(value);
                    }
                }
            }
            Err(invalid(&format!("{key} must be {min}..{max}")))
        };
        let max_commands = n("MAX_COMMANDS", 1, 1, 128)?;
        if max_commands > 1 && voters != 1 {
            return Err(invalid("group commit requires a single voter"));
        }
        Ok(Self {
            max_commands,
            max_wait_us: n("WAIT_US", 0, 0, 20_000)?,
            input_bytes: n("INPUT_BYTES", 1 << 20, 1_024, 8 << 20)?,
            frame_bytes: n("FRAME_BYTES", 1 << 20, 1_024, 8 << 20)?,
            ..Self::default()
        })
    }
}

fn eligible(event: &Inbound) -> io::Result<Option<usize>> {
    match event {
        Inbound::Client(Envelope {
            command: Command::Sql(q),
            reply,
            ..
        }) if !reply.is_closed() && q["guarded_request"] == true => {
            Ok(Some(serde_json::to_vec(q)?.len()))
        }
        _ => Ok(None),
    }
}

// Introduce barriers only in a purpose-built disposable test binary.
#[cfg(feature = "velocity-group-test-hooks")]
fn gate(name: &str, inbox: Option<&mpsc::Receiver<Inbound>>) -> io::Result<()> {
    let Some(dir) = std::env::var_os("TITAN_GROUP_TEST_DIR").filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let dir = std::path::PathBuf::from(dir);
    let hold = dir.join(format!("{name}.hold"));
    if hold.try_exists()? {
        let ready = dir.join(format!("{name}.ready"));
        let marker = std::fs::File::create_new(&ready)?;
        while hold.try_exists()? {
            // While the actor is paused, communicate queue depth only. The
            // harness sends the next client after observing each enqueue.
            if let Some(inbox) = inbox {
                marker.set_len(inbox.len() as u64)?;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(marker);
        std::fs::remove_file(ready)?;
    }
    if dir.join(format!("{name}.fail")).try_exists()? {
        return Err(io::Error::other("injected group failure"));
    }
    Ok(())
}

type Replies = std::vec::IntoIter<Result<Value, String>>;
impl Node {
    pub(super) async fn dispatch_group(
        &mut self,
        head: Inbound,
        inbox: &mut mpsc::Receiver<Inbound>,
    ) -> io::Result<()> {
        let limit = self.group.max_commands;
        if limit <= 1
            || self.quorum != 1
            || self.raft.role != Role::Leader
            || !self.pending.is_empty()
            || self.raft.stable.last_index() >= u64::MAX - limit as u64
        {
            return self.receive(head);
        }
        let Some(mut bytes) = eligible(&head)? else {
            return self.receive(head);
        };
        let Inbound::Client(first) = head else {
            unreachable!()
        };
        if bytes > self.group.input_bytes {
            self.group.singletons += 1;
            return self.client(first);
        }
        #[cfg(feature = "velocity-group-test-hooks")]
        gate("collect", Some(inbox))?;
        let deadline = first.received + Duration::from_micros(self.group.max_wait_us as u64);
        let mut batch = vec![first];
        let mut next = None;
        while batch.len() < limit {
            let item = match inbox.try_recv() {
                Ok(item) => item,
                Err(mpsc::error::TryRecvError::Empty) if Instant::now() < deadline => {
                    let Ok(Some(item)) =
                        tokio::time::timeout_at(deadline.into(), inbox.recv()).await
                    else {
                        break;
                    };
                    item
                }
                Err(_) => break,
            };
            // Never scan past an ineligible command or discard a lookahead.
            let Some(size) = eligible(&item)?.filter(|n| *n <= self.group.input_bytes - bytes)
            else {
                next = Some(item);
                break;
            };
            bytes += size;
            let Inbound::Client(env) = item else {
                unreachable!()
            };
            batch.push(env);
        }
        batch.retain(|e| !e.reply.is_closed());
        if batch.len() < 2 {
            if let Some(env) = batch.pop() {
                self.group.singletons += 1;
                self.client(env)?;
            }
        } else {
            self.propose_group(batch)?;
        }
        if let Some(event) = next {
            self.receive(event)?;
        }
        Ok(())
    }

    fn propose_group(&mut self, batch: Vec<Envelope>) -> io::Result<()> {
        let first = self.raft.stable.last_index() + 1;
        if self.engine.applied_index() + 1 != first
            || self.raft.stable.commit_index + 1 != first
            || self.group.pending.is_some()
        {
            return Err(invalid("group requires a fully applied prefix"));
        }
        let journal = self.journal.store.checkpoint_status();
        let count = batch.len();
        let mut accepted = 0;
        for Envelope {
            command,
            reply,
            received,
        } in batch
        {
            self.metrics.sql_requests += 1;
            if self.maintenance.reject_new_proposal(&self.engine) {
                let _ = reply.send(serde_json::json!({"ok":false,"code":"BUSY","reason":"MAINTENANCE_DEBT","proposed":false,
                        "error":"Proposal not submitted: local WAL admission watermark reached"}));
                continue;
            }
            let Command::Sql(query) = command else {
                return Err(invalid("non-SQL in proposal group"));
            };
            let Some((index, actions)) = self.raft.propose(query) else {
                return Err(invalid("group lost leader"));
            };
            if !actions.is_empty()
                || index != first + accepted
                || self.raft.stable.commit_index != index
            {
                return Err(invalid("not a contiguous single-voter proposal group"));
            }
            let delay = received.elapsed().as_nanos();
            self.group.queue_ns += delay;
            self.group.max_queue_ns = self.group.max_queue_ns.max(delay);
            self.pending.insert(
                index,
                Pending {
                    term: self.raft.stable.current_term,
                    received,
                    reply,
                },
            );
            accepted += 1;
        }
        // The preproposal watermark is stable throughout admission because
        // there is no intervening storage publication in this actor turn.
        if accepted == 0 {
            return Ok(());
        }
        if accepted != count as u64 {
            return Err(invalid("inconsistent group debt admission"));
        }
        self.group.pending = Some(PendingGroup {
            first,
            count,
            journal_sequence: journal.sequence,
            journal_bytes: journal.wal_bytes,
        });
        self.flush(Vec::new())
    }

    pub(super) fn apply_local_group(
        &mut self,
        first: u64,
        end: u64,
    ) -> io::Result<Option<Replies>> {
        let Some(p) = self.group.pending.take() else {
            return Ok(None);
        };
        let journal = self.journal.store.checkpoint_status();
        if first != p.first
            || end != first + (p.count as u64 - 1)
            || self.journal.committed_index() != end
            || journal.sequence.checked_sub(p.journal_sequence) != Some(1)
            || journal.wal_bytes <= p.journal_bytes
            || journal.poisoned
        {
            return Err(invalid("group missing durable journal frontier"));
        }
        #[cfg(feature = "velocity-group-test-hooks")]
        gate("journal", None)?;
        let mut cmds = Vec::with_capacity(p.count);
        for index in first..=end {
            let entry = self
                .raft
                .stable
                .entry(index)
                .ok_or_else(|| invalid("incomplete group"))?;
            if self.pending.get(&index).map(|p| p.term) != Some(entry.term) {
                return Err(invalid("group identity changed before apply"));
            }
            cmds.push(&entry.command);
        }
        let start = Instant::now();
        let before = self.engine.checkpoint_status();
        // An error drops the only Engine; the drive loop must fail-stop.
        let engine = self
            .engine
            .0
            .take()
            .ok_or_else(|| invalid("missing group owner"))?;
        let (engine, results) = engine.apply_group(first, &cmds, self.group.frame_bytes)?;
        let after = engine.checkpoint_status();
        if engine.applied_index() != end
            || results.len() != p.count
            || after.poisoned
            || after.sequence <= before.sequence
            || after.wal_bytes <= before.wal_bytes
        {
            return Err(invalid("group missing durable Engine frontier"));
        }
        #[cfg(feature = "velocity-group-test-hooks")]
        gate("durable", None)?;
        self.engine.0 = Some(engine);
        self.metrics.engine_apply.record(start.elapsed());
        let stats = &mut self.group;
        stats.commands += p.count as u64;
        *stats.sizes.entry(p.count).or_default() += 1;
        stats.journal_frames += 1;
        stats.engine_frames += after.sequence - before.sequence;
        stats.journal_wal_bytes += journal.wal_bytes - p.journal_bytes;
        stats.engine_wal_bytes += after.wal_bytes - before.wal_bytes;
        stats.last_index = Some(end);
        stats.last_journal_sequence = Some(journal.sequence);
        stats.last_engine_sequence = Some(after.sequence);
        Ok(Some(results.into_iter()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::tests::single;
    use serde_json::json;
    use tokio::sync::oneshot;

    fn config(voters: usize, k: &str, v: &str) -> io::Result<Batches> {
        Batches::parse(voters, |key| Ok((key == k).then(|| v.to_string())))
    }

    #[test]
    fn group_policy_fail_closed() {
        assert_eq!(config(1, "", "").unwrap().max_commands, 1);
        assert!(config(1, "TITAN_GROUP_MAX_COMMANDS", "128").is_ok());
        assert!(config(3, "TITAN_GROUP_MAX_COMMANDS", "8").is_err());
        for v in ["", "+1", "-1", "129", "0", "16 ", "1.5"] {
            assert!(config(1, "TITAN_GROUP_MAX_COMMANDS", v).is_err());
        }
        assert!(config(1, "TITAN_GROUP_INPUT_BYTES", "1023").is_err());
        assert!(config(1, "TITAN_GROUP_FRAME_BYTES", "8388609").is_err());
        assert!(config(1, "TITAN_GROUP_WAIT_US", "20001").is_err());
    }

    #[tokio::test]
    async fn group_fifo_boundaries_and_client_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, net, _) = single(dir.path());
        let mut node = Node::open(&cfg, net).unwrap();
        node.group = config(1, "TITAN_GROUP_MAX_COMMANDS", "8").unwrap();
        for _ in 0..50 {
            let actions = node.raft.tick();
            node.flush(actions).unwrap();
            if node.raft.role == Role::Leader {
                break;
            }
        }
        let (tx, mut rx) = mpsc::channel(24);
        let push = |cmd: Command| {
            let (reply, receiver) = oneshot::channel();
            tx.try_send(Inbound::Client(Envelope {
                command: cmd,
                reply,
                received: Instant::now(),
            }))
            .ok()
            .unwrap();
            receiver
        };
        let request = |sql: &str, id: usize| {
            Command::Sql(
                json!({"type":"sql","sql":sql,"guarded_request":true,"request_id":format!("r1.50.{id:032x}")}),
            )
        };
        let create = "CREATE TABLE t(id INTEGER PRIMARY KEY)";
        let insert = "INSERT INTO t VALUES (1)";
        let mut handles = [
            push(request(create, 1)),
            push(request(insert, 2)),
            push(request(insert, 2)), // equivalent retry from the same frame
            push(request(insert, 1)), // different command
            push(request(insert, 3)), // duplicate key
            push(Command::Status),    // stop at the read boundary
            push(request("DELETE FROM t WHERE id=1", 4)),
        ];
        node.dispatch_group(rx.recv().await.unwrap(), &mut rx)
            .await
            .unwrap();
        assert_eq!(rx.len(), 1);
        for (i, h) in handles.iter_mut().take(5).enumerate() {
            let reply = h.try_recv().unwrap();
            assert_eq!(reply["index"], i + 2);
            assert_eq!(reply["ok"], i < 3, "{reply}");
            if i >= 3 {
                assert_eq!(
                    reply["code"],
                    if i == 3 {
                        "REQUEST_ID_CONFLICT"
                    } else {
                        "SQL_ERROR"
                    }
                );
            }
        }
        let status = handles[5].try_recv().unwrap();
        // Existing Engine metric counts both the exact replay and the conflicting cache hit.
        assert_eq!(status["result"]["engine"]["deduplicated"], 2);
        assert_eq!(status["result"]["group_commit"]["commands"], 5);
        assert_eq!(status["result"]["group_commit"]["journal_frames"], 1);
        assert_eq!(status["result"]["group_commit"]["engine_frames"], 1);
        assert_eq!(status["result"]["applied_index"], 6);
        assert!(handles[6].try_recv().is_err());
        node.dispatch_group(rx.recv().await.unwrap(), &mut rx)
            .await
            .unwrap();
        assert_eq!(handles[6].try_recv().unwrap()["index"], 7);
    }
}
