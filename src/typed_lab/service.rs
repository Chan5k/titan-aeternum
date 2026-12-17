//! Serial driver for exactly one native Raft voter and one native Engine.
//! No peer I/O exists here. Journal fsync precedes Engine application and all
//! successful write replies. Resetting/reopening is an explicit user action.
use super::{admission::{Adopted, Locked}, protocol::{self, Command}};
use crate::raft::{Actions, Raft, Role, Stable};
use crate::tx::{self, Engine};
use crate::typed_lab_journal::Journal;
use serde_json::{json, Value};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::Duration;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn preflight(volume: &Locked) -> io::Result<(Stable, u64)> {
    let (j, e) = volume.probe_stores()?;
    let stable = Journal::preflight_lab(&j, volume.scope())?;
    let applied = tx::lab::preflight(&e, volume.scope())?;
    if applied > stable.commit_index {
        return Err(invalid("typed lab Engine recovery cursor exceeds actual Journal commit"));
    }
    volume.verify_links()?;
    Ok((stable, applied))
}

pub(super) fn init(vault: &Path, adopted: Adopted) -> io::Result<()> {
    let v = Locked::enter(vault, adopted, true)?;
    // Only the exclusive brand new slot can initialize physical files.
    let (journal, _) = Journal::open_lab(&v.journal_path(), v.scope(), true)?;
    let engine = Engine::open_lab(v.engine_path(), v.scope().to_owned(), true)?;
    let (stable, applied) = preflight(&v)?;
    if stable.commit_index != 0 || applied != 0
        || journal.committed_index() != 0 || engine.applied_index() != 0
    {
        return Err(invalid("typed lab initialization did not produce both empty native markers"));
    }
    // Store handles were fsynced by their native WAL barriers. Publish READY
    // last. An interruption before this point never becomes an implicit init.
    v.publish_ready()?;
    println!("{}", json!({"initialized":true,"scope":v.scope(),"committed":0,"applied":0}));
    Ok(())
}

pub(super) fn verify(vault: &Path, adopted: Adopted) -> io::Result<()> {
    let v = Locked::enter(vault, adopted, false)?;
    let (stable, applied) = preflight(&v)?;
    println!("{}", json!({"verified":true,"scope":v.scope(),"committed":stable.commit_index,"applied":applied}));
    Ok(())
}

struct Actor {
    raft: Raft,
    journal: Journal,
    engine: Engine,
    scope: String,
    next_context: u64,
}

fn no_peers(actions: Actions) -> io::Result<()> {
    if !actions.is_empty() {
        return Err(invalid("typed one-voter lab cannot emit peer actions"));
    }
    Ok(())
}

impl Actor {
    fn open(volume: &Locked) -> io::Result<Self> {
        // Both actual WALs, all scopes, topology, and durable envelopes have
        // been seen read-only under the same retained custody lock before
        // either existing storage layer can recover a physical file.
        let (expected, applied) = preflight(volume)?;
        if expected.log.len() >= protocol::MAX_ENTRIES {
            return Err(invalid("typed lab is at its no-compaction log limit"));
        }
        let (journal, stable) = Journal::open_lab(&volume.journal_path(), volume.scope(), false)?;
        let engine = Engine::open_lab(volume.engine_path(), volume.scope().to_owned(), false)?;
        if stable != expected || engine.applied_index() != applied {
            return Err(invalid("typed lab changed between preflight and native recovery"));
        }
        let raft = Raft::try_new(1, vec![1], stable, rand::random()).map_err(invalid)?;
        let mut a = Self { raft, journal, engine, scope: volume.scope().into(), next_context: 0 };
        a.replay()?;
        // Real single-voter election in the native Raft state machine, not
        // a fake leader flag. No timing guarantee or distributed quorum claim.
        for _ in 0..20 {
            let actions = a.raft.tick();
            a.flush(actions)?;
            if a.raft.role == Role::Leader {
                break;
            }
        }
        if a.raft.role != Role::Leader || a.raft.leader_id != Some(1) {
            return Err(invalid("typed single voter failed native self-election"));
        }
        Ok(a)
    }

    fn flush(&mut self, actions: Actions) -> io::Result<Option<Value>> {
        no_peers(actions)?;
        if self.raft.take_dirty() {
            self.journal.persist(&self.raft.stable)?;
        }
        self.replay()
    }

    fn replay(&mut self) -> io::Result<Option<Value>> {
        let commit = self.raft.stable.commit_index;
        if self.journal.committed_index() != commit || self.engine.applied_index() > commit {
            return Err(invalid("typed lab native commit/applied barrier mismatch"));
        }
        let mut last = None;
        for i in self.engine.applied_index() + 1..=commit {
            let e = &self.raft.stable.entry(i).ok_or_else(|| invalid("missing typed lab committed entry"))?.command;
            let command = if e.is_null() { Value::Null } else { protocol::open_entry(e, &self.scope)? };
            // A valid proposal was previewed before the Journal, or loaded
            // from the exact adopted same-binary profile. An inconsistent
            // replay result is fatal, not an ordinary successful reply.
            let result = self.engine.apply(i, &command)?.map_err(invalid)?;
            if self.engine.applied_index() != i {
                return Err(invalid("typed lab Engine failed to apply the selected durable index"));
            }
            last = Some(result);
        }
        Ok(last)
    }

    fn request(&mut self, command: Command) -> io::Result<Result<Value, String>> {
        match command {
            Command::Status => Ok(Ok(json!({
                "voter":1, "role":"leader", "term":self.raft.stable.current_term,
                "journal_committed":self.journal.committed_index(), "engine_applied":self.engine.applied_index(),
                "journal_wal_sequence":self.journal.store.stats().sequence,
                "engine_wal_sequence":self.engine.stats()["storage"]["sequence"],
            }))),
            Command::Read(read) => {
                self.next_context = self.next_context.checked_add(1).ok_or_else(|| invalid("read context exhausted"))?;
                let (index, actions) = self.raft.start_read(self.next_context).ok_or_else(|| invalid("typed local read barrier unavailable"))?;
                no_peers(actions)?;
                if self.journal.committed_index() != index || self.engine.applied_index() != index {
                    return Err(invalid("typed local read precedes durable apply"));
                }
                Ok(self.engine.read_committed(&read))
            }
            Command::Write(write) => {
                if self.raft.stable.log.len() + 1 >= protocol::MAX_ENTRIES {
                    return Ok(Err("typed one-voter lab hit the disposable volume write cap".into()));
                }
                let sql = write["sql"].as_str().ok_or_else(|| invalid("missing admitted typed write"))?;
                let params = write["params"].as_array().ok_or_else(|| invalid("missing admitted typed parameters"))?;
                if let Err(why) = self.engine.check_lab_write(sql, params) {
                    return Ok(Err(why));
                }
                let envelope = protocol::seal_entry(write, &self.scope)?;
                let (at, actions) = self.raft.propose(envelope).ok_or_else(|| invalid("typed local write lost the native leader"))?;
                let result = self.flush(actions)?.ok_or_else(|| invalid("typed local write was not durably applied"))?;
                if self.journal.committed_index() != at || self.engine.applied_index() != at {
                    return Err(invalid("typed local write response index mismatch"));
                }
                Ok(Ok(json!({"index":at,"result":result})))
            }
        }
    }
}

fn one_frame(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut bounded = BufReader::new(stream).take((protocol::MAX_FRAME + 1) as u64);
    bounded.read_until(b'\n', &mut bytes)?;
    if bytes.len() > protocol::MAX_FRAME || bytes.pop() != Some(b'\n') {
        return Err(invalid("expected one bounded newline-terminated typed lab request"));
    }
    Ok(bytes)
}

fn send(stream: &mut UnixStream, reply: Result<Value, String>) -> io::Result<()> {
    let data = match reply {
        Ok(v) => json!({"ok":true,"result":v}),
        Err(e) => json!({"ok":false,"error":e}),
    };
    let bytes = serde_json::to_vec(&data)?;
    if bytes.len() > protocol::MAX_REPLY {
        stream.write_all(b"{\"ok\":false,\"error\":\"typed lab reply exceeds bound\"}\n")?;
    } else {
        stream.write_all(&bytes)?;
        stream.write_all(b"\n")?;
    }
    Ok(())
}

pub(super) fn serve(vault: &Path, adopted: Adopted) -> io::Result<()> {
    let volume = Locked::enter(vault, adopted, false)?;
    let mut actor = Actor::open(&volume)?;
    // Same retained custody lock through physical recovery, local election,
    // listener lifetime and shutdown. Owner-only DAC plus SO_PEERCRED.
    let (anchor, display) = volume.socket_paths()?;
    let listener = UnixListener::bind(&anchor)?;
    std::fs::set_permissions(&anchor, std::fs::Permissions::from_mode(0o600))?;
    println!("{}", json!({"ready":true,"scope":volume.scope(),"unix_socket":display,"voter":1,"transport":"unix-owner-only"}));
    io::stdout().flush()?;
    for stream in listener.incoming() {
        let mut stream = stream?;
        let peer = rustix::net::sockopt::socket_peercred(&stream)?;
        if peer.uid.as_raw() != volume.uid() {
            continue;
        }
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        let command = match one_frame(&mut stream).and_then(|frame| protocol::decode(&frame, volume.scope())) {
            Ok(command) => command,
            Err(error) => {
                let _ = send(&mut stream, Err(error.to_string()));
                continue;
            }
        };
        let response = actor.request(command)?;
        // A dropped client after the native commit does not undo the write.
        // This V1 lab exposes no transparent retries or receipt API.
        let _ = send(&mut stream, response);
    }
    Ok(())
}
