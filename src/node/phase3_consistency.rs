//! Actor boundary tests: a real local journal and engine with a deterministic
//! delivery schedule. No listening ports. Outbound links are blocked; remote
//! voters execute the real pure Raft transition on manually delivered packets.
use super::*;
use crate::protocol::Direction;
use std::path::Path;
use titan::raft::Stable;
use tokio::sync::oneshot::error::TryRecvError;

pub(super) fn receive(n: &mut Node, from: u64, rpc: Rpc) {
    n.receive(Inbound::Peer {
        from,
        rpc,
        generation: None,
    })
    .unwrap();
}

fn client(n: &mut Node) -> oneshot::Receiver<Value> {
    let (reply, rx) = oneshot::channel();
    n.receive(Inbound::Client(Envelope {
        command: Command::Query(json!({"type":"sql","sql":"SELECT 40+2"})),
        received: Instant::now(),
        reply,
    }))
    .unwrap();
    rx
}

fn pending(rx: &mut oneshot::Receiver<Value>) {
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

pub(super) fn ballot(path: &Path) -> (Node, Vec<Raft>) {
    let ids = vec![1, 2, 3, 4, 5];
    let mut peers: Vec<_> = (2..=5)
        .map(|id| Raft::new(id, ids.clone(), Stable::default(), id))
        .collect();
    let n = elect(path, &mut peers);
    assert_eq!(n.raft.stable.commit_index, 0);
    (n, peers)
}

fn elect(path: &Path, peers: &mut [Raft]) -> Node {
    let ids = [1, 2, 3, 4, 5];
    let cfg = Config {
        id: 1,
        peers: ids.iter().map(|&id| (id, "127.0.0.1:0".into())).collect(),
        internal: false,
        bind: "127.0.0.1:0".parse().unwrap(),
        data: path.into(),
    };
    let keys = Credentials::new(
        "test-local-consistency-a".into(),
        "test-local-consistency-b".into(),
        None,
    )
    .unwrap();
    let (tx, _) = mpsc::channel(20);
    let mut n = Node::open(&cfg, Arc::new(Network::new(keys, tx, 1, false))).unwrap();
    for link in n.links.values_mut() {
        link.change(Direction::Out, true, 0, 0);
    }
    for _ in 0..21 {
        let actions = n.raft.tick();
        n.flush(actions.clone()).unwrap();
        if n.raft.role != Role::Candidate {
            continue;
        }
        // Dispatch the actual candidate packets; two votes plus self suffice.
        for (id, rpc) in actions {
            let p = &mut peers[id as usize - 2];
            let reply = p.step(1, rpc).pop().unwrap().1;
            receive(&mut n, id, reply);
        }
        break;
    }
    assert_eq!(n.raft.role, Role::Leader);
    n
}

pub(super) fn commit_barrier(n: &mut Node, peers: &mut [Raft]) {
    let packet = Rpc::AppendEntries {
        term: n.raft.stable.current_term,
        prev_index: 0,
        prev_term: 0,
        entries: n.raft.stable.log.clone(),
        leader_commit: n.raft.stable.commit_index,
    };
    for p in peers {
        let reply = p.step(1, packet.clone()).pop().unwrap().1;
        receive(n, p.id, reply);
    }
    assert_eq!(n.engine.applied_index(), n.raft.stable.last_index());
    assert_eq!(
        n.raft.stable.term_at(n.engine.applied_index()),
        Some(n.raft.stable.current_term)
    );
    n.read_tick().unwrap();
}

pub(super) fn probe(n: &Node, p: &mut Raft) -> Rpc {
    let r = n.read_round.as_ref().unwrap();
    let (idx, actions) = n.raft.start_read(r.context).unwrap();
    assert_eq!(idx, r.min_index);
    let packet = actions.into_iter().find(|(to, _)| *to == p.id).unwrap().1;
    let (to, reply) = p.step(n.raft.id, packet).pop().unwrap();
    assert_eq!(to, n.raft.id);
    assert!(matches!(reply, Rpc::ReadAck { accepted: true, .. }));
    reply
}

#[test]
fn ack_set_is_fresh_per_batch_and_compaction_preserves_the_fence() {
    let dir = tempfile::tempdir().unwrap();
    let (mut n, mut peers) = ballot(dir.path());
    let mut first = client(&mut n);
    n.read_tick().unwrap();
    pending(&mut first);
    assert!(
        n.read_round.is_none(),
        "must commit current-term barrier first"
    );
    commit_barrier(&mut n, &mut peers);
    let first_context = n.read_context;
    let ack2 = probe(&n, &mut peers[0]);
    let ack3 = probe(&n, &mut peers[1]);
    let term = n.raft.stable.current_term;
    let mut queued = client(&mut n);
    for id in [1, 2, 2, 2, 6] {
        receive(&mut n, id, ack2.clone());
    }
    receive(
        &mut n,
        4,
        Rpc::ReadAck {
            term,
            context: first_context,
            accepted: false,
        },
    );
    pending(&mut first);
    assert_eq!(
        n.read_round.as_ref().unwrap().voters,
        BTreeSet::from([1, 2])
    );
    n.compact_applied().unwrap();
    assert_eq!(n.raft.stable.base_index(), 1);
    receive(&mut n, 3, ack3.clone());
    let answer = first.try_recv().unwrap();
    assert_eq!(answer["result"]["rows"], json!([[42]]));
    assert_eq!(answer["index"], 1);
    assert_eq!(answer["read_path"], "quorum");
    assert_eq!(n.read_context, first_context + 1);
    for (id, ack) in [(2, ack2), (3, ack3)] {
        receive(&mut n, id, ack);
    }
    pending(&mut queued);
    assert_eq!(n.read_round.as_ref().unwrap().voters, BTreeSet::from([1]));
    for p in &mut peers[2..] {
        let ack = probe(&n, p);
        receive(&mut n, p.id, ack);
    }
    assert_eq!(queued.try_recv().unwrap()["result"]["rows"], json!([[42]]));
    assert_eq!(n.quorum_rounds, 2);
    assert_eq!(
        n.raft.stable.last_index(),
        1,
        "read-only barriers are not log proposals"
    );
}

#[test]
fn higher_term_invalidates_active_and_queued_batches_even_with_late_ack() {
    let dir = tempfile::tempdir().unwrap();
    let (mut n, mut peers) = ballot(dir.path());
    commit_barrier(&mut n, &mut peers);
    let mut current = client(&mut n);
    let mut next = client(&mut n);
    let ack2 = probe(&n, &mut peers[0]);
    let ack3 = probe(&n, &mut peers[1]);
    receive(&mut n, 2, ack2);
    pending(&mut current);
    pending(&mut next);
    let term = n.raft.stable.current_term + 1;
    receive(
        &mut n,
        4,
        Rpc::RequestVote {
            term,
            last_index: 1,
            last_term: term - 1,
        },
    );
    receive(&mut n, 3, ack3);
    for rx in [&mut current, &mut next] {
        let denial = rx.try_recv().unwrap();
        assert_eq!(denial["code"], "NOT_LEADER");
        assert_eq!(denial["term"], term);
    }
    assert!(n.read_queue.is_empty() && n.read_round.is_none());
    assert_eq!(n.quorum_rounds, 0);
}

#[test]
fn timed_out_batch_cannot_supply_votes_to_a_later_read() {
    let dir = tempfile::tempdir().unwrap();
    let (mut n, mut peers) = ballot(dir.path());
    commit_barrier(&mut n, &mut peers);
    let mut timed = client(&mut n);
    let mut fresh = client(&mut n);
    let old = [probe(&n, &mut peers[0]), probe(&n, &mut peers[1])];
    // Force only this job beyond the real timeout; no sleeps or clock assumptions.
    n.read_round.as_mut().unwrap().jobs[0].received -= READ_TIMEOUT;
    n.read_tick().unwrap();
    assert_eq!(timed.try_recv().unwrap()["code"], "TIMEOUT");
    for (id, packet) in [2, 3].into_iter().zip(old) {
        receive(&mut n, id, packet);
    }
    pending(&mut fresh);
    for p in &mut peers[..2] {
        let ack = probe(&n, p);
        receive(&mut n, p.id, ack);
    }
    assert_eq!(fresh.try_recv().unwrap()["result"]["rows"], json!([[42]]));
    assert_eq!(n.quorum_rounds, 1);
}

#[test]
fn restarted_process_may_reuse_context_but_never_an_old_terms_votes() {
    let dir = tempfile::tempdir().unwrap();
    let (mut n, mut peers) = ballot(dir.path());
    commit_barrier(&mut n, &mut peers);
    let mut interrupted = client(&mut n);
    let context = n.read_context;
    let term = n.raft.stable.current_term;
    let stale = [probe(&n, &mut peers[0]), probe(&n, &mut peers[1])];
    drop(n);
    assert_eq!(interrupted.try_recv(), Err(TryRecvError::Closed));
    // Preserve all four remote states and the real leader journal.
    let mut n = elect(dir.path(), &mut peers);
    assert!(n.raft.stable.current_term > term);
    commit_barrier(&mut n, &mut peers);
    let mut new_read = client(&mut n);
    assert_eq!(context, n.read_context);
    for (id, ack) in [2, 3].into_iter().zip(stale) {
        receive(&mut n, id, ack);
    }
    pending(&mut new_read);
    assert_eq!(n.read_round.as_ref().unwrap().voters, BTreeSet::from([1]));
    for p in &mut peers[..2] {
        let ack = probe(&n, p);
        receive(&mut n, p.id, ack);
    }
    let value = new_read.try_recv().unwrap();
    assert_eq!(value["result"]["rows"], json!([[42]]));
    assert_eq!(value["term"], term + 1);
    assert_eq!(value["index"], 2);
}

#[test]
fn phase5_oversized_snapshot_defers_without_losing_the_committed_log() {
    let dir = tempfile::tempdir().unwrap();
    let (mut n, mut peers) = ballot(dir.path());
    commit_barrier(&mut n, &mut peers);
    let base = n.raft.stable.base_index();
    let original = n.raft.stable.log.clone();
    assert!(!n.compact_applied_to(16).unwrap());
    assert_eq!(n.raft.stable.base_index(), base);
    assert_eq!(n.raft.stable.log, original);
    assert!(n.status()["snapshot_compaction_deferred"].is_object());
    assert_eq!(
        n.status()["snapshot_compaction_deferred"]["retry_at"],
        COMPACT_AFTER
    );
    assert!(!n.should_compact());
    let (sender, mut receiver) = oneshot::channel();
    n.receive(Inbound::Client(Envelope {
        command: Command::Sql(json!({"type":"sql","sql":"SELECT 123"})),
        received: Instant::now(),
        reply: sender,
    }))
    .unwrap();
    commit_barrier(&mut n, &mut peers);
    assert_eq!(
        receiver.try_recv().unwrap()["result"]["rows"],
        json!([[123]])
    );
    assert!(n.compact_applied().unwrap());
    assert_eq!(n.raft.stable.base_index(), n.engine.applied_index());
    assert!(n.status()["snapshot_compaction_deferred"].is_null());
}
