//! Exercise the real pure Raft transitions and the same stream ticket window
//! used by the native actor. This models completed durable writes; OS crash
//! behavior and socket reuse are covered separately by the native harness.
use super::*;
use titan::raft::{Entry, Stable};

fn elect(leader: &mut Raft, quorum: u64) {
    leader.enable_pull_replication();
    for _ in 0..21 {
        leader.tick();
        if leader.role == Role::Candidate {
            break;
        }
    }
    for from in 2..=quorum {
        assert!(leader
            .step(
                from,
                Rpc::Vote {
                    term: leader.stable.current_term,
                    granted: true,
                }
            )
            .is_empty());
    }
    assert_eq!(leader.role, Role::Leader);
}

fn cluster(size: u64) -> (Raft, Raft) {
    let ids = (1..=size).collect::<Vec<_>>();
    let mut leader = Raft::new(1, ids.clone(), Stable::default(), 0);
    elect(&mut leader, 1 + size / 2);
    (leader, Raft::new(2, ids, Stable::default(), 0))
}

fn begin(leader: &Raft, peer: u64) -> Window {
    let mut w = Window::new(peer);
    w.begin(leader).unwrap();
    w
}

fn next(w: &mut Window, leader: &Raft, follower: &mut Raft) -> (Ticket, Rpc) {
    let now = Instant::now();
    let rpc = w.candidate(leader, now).expect("packet");
    let bytes = serde_json::to_vec(&rpc).unwrap().len();
    let ticket = w.track(&rpc, bytes, now).unwrap().unwrap();
    assert_eq!(w.peer, follower.id);
    let response = follower.step(leader.id, rpc).pop().unwrap().1;
    (ticket, response)
}

fn deliver(w: &mut Window, leader: &mut Raft, msg: &(Ticket, Rpc)) {
    match w.complete(leader, msg.0, &msg.1) {
        Outcome::Accepted => assert!(leader.step(w.peer, msg.1.clone()).is_empty()),
        Outcome::Ignore => {}
        _ => panic!("unexpected rejection"),
    }
}

// Five voters. Distinct responses from two followers are needed in addition
// to the leader. A fast peer advancing through all three slots never suffices.
#[test]
fn every_cross_peer_completion_order_and_duplicate_prefix_respects_quorum() {
    fn permutations(a: &mut [usize], first: usize, n: &mut usize) {
        if first < a.len() {
            for i in first..a.len() {
                a.swap(first, i);
                permutations(a, first + 1, n);
                a.swap(first, i);
            }
            return;
        }
        let (mut leader, f) = cluster(5);
        let mut followers = [f, Raft::new(3, (1..=5).collect(), Stable::default(), 7)];
        let mut windows = [begin(&leader, 2), begin(&leader, 3)];
        let mut messages = vec![];
        for i in 0..3 {
            if i != 0 {
                leader.propose(json!(i)).unwrap();
            }
            for p in 0..2 {
                messages.push(next(&mut windows[p], &leader, &mut followers[p]));
            }
        }
        let mut proven = [0; 2];
        for &idx in a.iter() {
            let p = idx % 2;
            proven[p] = proven[p].max(1 + (idx / 2) as u64);
            for _ in 0..2 {
                deliver(&mut windows[p], &mut leader, &messages[idx]);
                assert_eq!(leader.stable.commit_index, proven[0].min(proven[1]));
                assert_eq!(leader.match_index[&(2 + p as u64)], proven[p]);
            }
        }
        for win in windows {
            assert_eq!(win.bytes, 0);
        }
        *n += 1;
    }
    let mut n = 0;
    permutations(&mut [0, 1, 2, 3, 4, 5], 0, &mut n);
    assert_eq!(n, 720);
}

#[test]
fn stale_connection_peer_request_interval_term_and_leadership_are_fenced() {
    let (mut leader, mut f) = cluster(3);
    let mut w = begin(&leader, 2);
    let (old, ack) = next(&mut w, &leader, &mut f);
    w.reset();
    w.begin(&leader).unwrap();
    let (current, ack2) = next(&mut w, &leader, &mut f);
    assert_eq!(ack, ack2);
    for other in [
        old,
        Ticket { peer: 3, ..current },
        Ticket {
            request: 99,
            ..current
        },
        Ticket { term: 2, ..current },
    ] {
        assert!(matches!(w.complete(&leader, other, &ack), Outcome::Ignore));
    }
    leader.propose(json!(7)).unwrap();
    for (prev, index, term) in [(0, 2, 1), (1, 1, 1), (0, 1, 0), (0, 1, 2)] {
        let wrong = Rpc::AppendReply {
            term,
            prev_index: prev,
            index,
            success: true,
        };
        assert!(matches!(
            w.complete(&leader, current, &wrong),
            Outcome::Invalid
        ));
    }
    let prior = leader.stable.log[0].term;
    let second = next(&mut w, &leader, &mut f);
    leader.stable.log[0].term = prior + 1;
    assert!(matches!(
        w.complete(&leader, second.0, &second.1),
        Outcome::Invalid
    ));
    leader.stable.log[0].term = prior;
    assert_eq!(leader.stable.commit_index, 0);
    let higher = Rpc::AppendReply {
        term: 2,
        prev_index: 0,
        index: 1,
        success: false,
    };
    assert!(matches!(
        w.complete(&leader, current, &higher),
        Outcome::Backtrack
    ));
    leader.step(2, higher);
    assert_eq!(leader.role, Role::Follower);
    assert!(matches!(
        w.complete(&leader, current, &ack),
        Outcome::Ignore
    ));
    elect(&mut leader, 2);
    assert!(leader.stable.current_term > 2);
    assert!(matches!(
        w.complete(&leader, current, &ack),
        Outcome::Ignore
    ));
    assert_eq!(leader.stable.commit_index, 0);
}

#[test]
fn divergent_suffix_uses_core_hint_and_cannot_commit_prior_term_alone() {
    let ids = vec![1, 2, 3];
    let stable = |term| Stable {
        current_term: 3,
        commit_index: 1,
        log: (1..=34)
            .map(|i| Entry {
                term: if i == 1 { 1 } else { term },
                command: if i == 1 { json!(0) } else { json!(term) },
            })
            .collect(),
        ..Default::default()
    };
    let mut leader = Raft::new(1, ids.clone(), stable(3), 9);
    let mut follower = Raft::new(2, ids, stable(2), 9);
    elect(&mut leader, 2);
    let mut w = begin(&leader, 2);
    let reject = next(&mut w, &leader, &mut follower);
    leader.propose(json!(71)).unwrap();
    let obsolete = next(&mut w, &leader, &mut follower);
    assert!(matches!(
        w.complete(&leader, reject.0, &reject.1),
        Outcome::Backtrack
    ));
    w.reset();
    leader.step(2, reject.1);
    assert_eq!(leader.match_index[&2], 0);
    assert_eq!(leader.next_index[&2], 2);
    w.begin(&leader).unwrap();
    let first = next(&mut w, &leader, &mut follower);
    let second = next(&mut w, &leader, &mut follower);
    assert!(matches!(
        w.complete(&leader, obsolete.0, &obsolete.1),
        Outcome::Ignore
    ));
    deliver(&mut w, &mut leader, &first);
    assert_eq!(leader.match_index[&2], 33);
    assert_eq!(leader.stable.commit_index, 1);
    deliver(&mut w, &mut leader, &second);
    assert_eq!(leader.stable.commit_index, 36);
    assert_eq!(follower.stable.log, leader.stable.log);
}

#[test]
fn compaction_invalidates_pending_tickets_and_serializes_snapshot_chunks() {
    let (mut leader, mut follower) = cluster(3);
    let mut lag = Raft::new(3, vec![1, 2, 3], Stable::default(), 1);
    let mut slow = begin(&leader, 3);
    let old = next(&mut slow, &leader, &mut lag);
    let mut fast = begin(&leader, 2);
    leader.propose(json!(8)).unwrap();
    let result = next(&mut fast, &leader, &mut follower);
    deliver(&mut fast, &mut leader, &result);
    leader.compact(2, vec![3; 140_000]).unwrap();
    assert!(matches!(
        slow.complete(&leader, old.0, &old.1),
        Outcome::Ignore
    ));
    slow.reset();
    slow.begin(&leader).unwrap();
    leader.propose(json!(9)).unwrap();
    for n in 0..3 {
        let msg = next(&mut slow, &leader, &mut lag);
        assert!(matches!(msg.1,Rpc::SnapshotAck{installed,..} if installed==(n==2)));
        assert!(slow.candidate(&leader, Instant::now()).is_none());
        let mut wrong = msg.1.clone();
        if let Rpc::SnapshotAck { digest, .. } = &mut wrong {
            digest[0] ^= 1;
        }
        assert!(matches!(
            slow.complete(&leader, msg.0, &wrong),
            Outcome::Invalid
        ));
        deliver(&mut slow, &mut leader, &msg);
        assert_eq!(leader.match_index[&3], if n == 2 { 2 } else { 0 });
    }
    let tail = next(&mut slow, &leader, &mut lag);
    deliver(&mut slow, &mut leader, &tail);
    assert_eq!(leader.match_index[&3], 3);
    assert_eq!(leader.stable.snapshot, lag.stable.snapshot);
    assert_eq!(leader.stable.log, lag.stable.log);
}

#[test]
fn count_byte_and_heartbeat_limits_hold_independently() {
    let (mut leader, mut f) = cluster(3);
    let mut w = begin(&leader, 2);
    let now = Instant::now();
    let rpc = w.candidate(&leader, now).unwrap();
    let ticket = w.track(&rpc, BYTE_LIMIT, now).unwrap().unwrap();
    assert!(w.track(&rpc, 1, now).unwrap().is_none());
    let reply = f.step(1, rpc).pop().unwrap().1;
    deliver(&mut w, &mut leader, &(ticket, reply));
    assert_eq!(w.bytes, 0);
    let beat = next(&mut w, &leader, &mut f);
    deliver(&mut w, &mut leader, &beat);
    assert!(w.candidate(&leader, w.last_send.unwrap()).is_none());
    assert!(w
        .candidate(&leader, w.last_send.unwrap() + HEARTBEAT)
        .is_some());
    for i in 0..DEPTH {
        leader.propose(json!(i)).unwrap();
        next(&mut w, &leader, &mut f);
    }
    leader.propose(json!(10)).unwrap();
    assert!(w.candidate(&leader, Instant::now()).is_none());
    assert_eq!(w.pending.len(), DEPTH);
}

#[test]
fn seeded_delivery_drop_duplicate_reconnect_and_retry_100000() {
    use rand::{RngCore, SeedableRng};
    for seed in 0..100_000 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let (mut leader, mut f) = cluster(3);
        let mut w = begin(&leader, 2);
        let mut packets = vec![];
        for i in 0..DEPTH {
            if i != 0 {
                leader.propose(json!(i)).unwrap();
            }
            packets.push(next(&mut w, &leader, &mut f));
        }
        let mut frontier = 0;
        for _ in 0..8 {
            let choice = rng.next_u32() as usize;
            if choice % 11 == 0 {
                w.reset();
                w.begin(&leader).unwrap();
            }
            let idx = (choice >> 8) % DEPTH;
            let msg = &packets[idx];
            if msg.0.generation == w.generation {
                frontier = frontier.max(1 + idx as u64);
            }
            deliver(&mut w, &mut leader, msg);
            assert_eq!(leader.match_index[&2], frontier, "seed {seed}");
            assert_eq!(leader.stable.commit_index, frontier, "seed {seed}");
        }
        // Lose the remaining replies, reconnect, and resend the same prefix.
        // No follower-side duplicates and no phantom unconfirmed advance.
        w.reset();
        w.begin(&leader).unwrap();
        let reply = next(&mut w, &leader, &mut f);
        deliver(&mut w, &mut leader, &reply);
        assert_eq!(leader.stable.commit_index, DEPTH as u64);
        assert_eq!(leader.stable.log, f.stable.log);
    }
}

#[test]
fn retry_backoff_is_bounded_and_link_reset_clears_outstanding_tickets() {
    let (leader, mut follower) = cluster(3);
    let mut pipe = Pipeline::new(2);
    pipe.window.begin(&leader).unwrap();
    let old = next(&mut pipe.window, &leader, &mut follower);
    for expected in [10, 20, 40, 80, 160, 200, 200] {
        pipe.retry();
        assert_eq!(pipe.backoff_ms, expected);
        assert!(pipe.window.pending.is_empty());
        assert_eq!(pipe.window.bytes, 0);
        pipe.window.begin(&leader).unwrap();
        assert!(matches!(
            pipe.window.complete(&leader, old.0, &old.1),
            Outcome::Ignore
        ));
    }
    pipe.disconnect();
    assert_eq!(pipe.backoff_ms, 0);
    assert!(pipe.retry_at.is_none());
}

#[tokio::test]
async fn reply_requires_authenticated_peer_matching_socket_and_stream_ticket() {
    let (tx, mut inbox) = mpsc::channel(4);
    let mut net = Network::new(
        Credentials::new(
            "fixture-admin-00000001".into(),
            "fixture-peer-00000001".into(),
            None,
        )
        .unwrap(),
        tx,
        2,
        false,
    );
    net.pipeline = true;
    let ack = Rpc::AppendReply {
        term: 1,
        prev_index: 0,
        index: 1,
        success: true,
    };
    let frame = net.encode(&ack).unwrap();
    // Even a properly authenticated, otherwise valid ACK on a legacy socket
    // must not enter the actor or advance a stream match.
    let (mut client, mut server) = tokio::io::duplex(1024);
    client.write_all(&frame).await.unwrap();
    assert!(net
        .dispatch(&mut server, Identity::Voter(2))
        .await
        .is_none());
    assert!(inbox.try_recv().is_err());
    let mut wrong_credential = frame.clone();
    let p = wrong_credential
        .windows(12)
        .position(|s| s == b"fixture-peer")
        .unwrap();
    wrong_credential[p] = b'x';
    for (bytes, identity, peer) in [
        (&frame, Identity::Voter(3), 2),
        (&frame, Identity::Voter(2), 3),
        (&wrong_credential, Identity::Voter(2), 2),
        (&frame, Identity::Role(crate::protocol::Principal::Admin), 2),
    ] {
        let mut reader = BufReader::new(bytes.as_slice());
        assert!(net.read_peer(&mut reader, identity, peer).await.is_err());
    }
    let mut reader = BufReader::new(frame.as_slice());
    assert_eq!(
        net.read_peer(&mut reader, Identity::Voter(2), 2)
            .await
            .unwrap()
            .0,
        ack
    );
}
