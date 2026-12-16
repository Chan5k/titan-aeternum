use super::*;
use serde_json::json;

fn entry(term: u64, n: u64) -> Entry {
    Entry {
        term,
        command: Value::from(n),
    }
}

fn existing(term: u64, commit_index: u64, log: Vec<Entry>) -> Raft {
    Raft::new(
        1,
        vec![1, 2, 3, 4, 5],
        Stable {
            current_term: term,
            voted_for: None,
            snapshot: None,
            log,
            commit_index,
        },
        17,
    )
}

fn step_vote(n: &mut Raft, from: u64) {
    n.step(
        from,
        Rpc::Vote {
            term: n.stable.current_term,
            granted: true,
        },
    );
}

fn ack(n: &mut Raft, peer: u64, prev: u64, index: u64, success: bool) -> Actions {
    n.step(
        peer,
        Rpc::AppendReply {
            term: n.stable.current_term,
            prev_index: prev,
            index,
            success,
        },
    )
}

fn append(
    n: &mut Raft,
    term: u64,
    prev_index: u64,
    prev_term: u64,
    entries: Vec<Entry>,
    leader_commit: u64,
) -> Rpc {
    n.step(
        2,
        Rpc::AppendEntries {
            term,
            prev_index,
            prev_term,
            entries,
            leader_commit,
        },
    )
    .remove(0)
    .1
}

#[test]
fn rejects_stale_history_and_preserves_a_single_vote_across_reboot() {
    let mut n = existing(3, 1, vec![entry(3, 1)]);
    let vote = |last_term| Rpc::RequestVote {
        term: 4,
        last_index: 5,
        last_term,
    };
    assert!(matches!(
        n.step(2, vote(2))[0].1,
        Rpc::Vote { granted: false, .. }
    ));
    assert!(n.take_dirty()); // higher term, even though vote denied
    assert!(matches!(
        n.step(2, vote(3))[0].1,
        Rpc::Vote { granted: true, .. }
    ));
    assert!(n.take_dirty());
    let saved: Stable = serde_json::from_slice(&serde_json::to_vec(&n.stable).unwrap()).unwrap();
    let mut restarted = Raft::new(1, vec![1, 2, 3, 4, 5], saved, 99);
    assert!(matches!(
        restarted.step(3, vote(3))[0].1,
        Rpc::Vote { granted: false, .. }
    ));
    assert!(matches!(
        restarted.step(2, vote(3))[0].1,
        Rpc::Vote { granted: true, .. }
    ));
    assert!(!restarted.take_dirty());
}

#[test]
fn duplicate_votes_cannot_elect_and_minority_cannot_commit() {
    let mut n = existing(0, 0, vec![]);
    let out = n.campaign();
    assert_eq!(out.len(), 4);
    step_vote(&mut n, 2);
    step_vote(&mut n, 2);
    step_vote(&mut n, 42);
    assert_eq!(n.role, Role::Candidate);
    assert!(n.propose(json!(5)).is_none());
    step_vote(&mut n, 3);
    assert_eq!(n.role, Role::Leader);
    let (index, _) = n.propose(json!(9)).unwrap();
    for _ in 0..5 {
        ack(&mut n, 2, 0, index, true);
    }
    assert_eq!(n.stable.commit_index, 0);
    for _ in 0..QUORUM_WINDOW {
        n.tick();
    }
    assert_eq!(n.role, Role::Follower);
    assert_eq!(n.stable.commit_index, 0);
    assert_eq!(n.stable.voted_for, Some(1));
}

#[test]
fn old_term_quorum_is_not_a_commit_and_out_of_order_rejections_do_not_rewind_match() {
    // Lagging voters first catch up to inherited entries, which alone
    // cannot commit. Acknowledgement of the current-term no-op can.
    let mut n = existing(4, 0, vec![entry(3, 7), entry(4, 8)]);
    n.campaign();
    step_vote(&mut n, 2);
    step_vote(&mut n, 3);
    assert_eq!(n.stable.log[2].command, Value::Null);
    for i in [2, 3] {
        ack(&mut n, i, 2, 1, false);
        ack(&mut n, i, 0, 2, true);
    }
    assert_eq!(n.stable.commit_index, 0);
    ack(&mut n, 3, 2, 3, true);
    ack(&mut n, 2, 2, 3, true);
    assert_eq!(n.stable.commit_index, 3);
    assert!(ack(&mut n, 2, 2, 1, false).is_empty());
    assert_eq!(n.next_index[&2], 4);
    assert_eq!(n.match_index[&2], 3);
    n.step(
        5,
        Rpc::Vote {
            term: 6,
            granted: false,
        },
    );
    assert_eq!(n.role, Role::Follower);
    assert!(n.take_dirty());
    assert_eq!(n.stable.current_term, 6);
    assert!(n.stable.voted_for.is_none());
}

#[test]
fn delayed_heartbeat_cannot_commit_a_divergent_suffix_or_shorten_the_log() {
    let mut n = existing(3, 1, vec![entry(1, 10), entry(2, 20), entry(3, 30)]);
    assert!(matches!(
        append(&mut n, 4, 1, 1, vec![], 3),
        Rpc::AppendReply {
            success: true,
            index: 1,
            ..
        }
    ));
    assert_eq!(n.stable.commit_index, 1);
    assert_eq!(n.stable.last_index(), 3);
    append(&mut n, 4, 1, 1, vec![entry(4, 25)], 2);
    assert_eq!(n.stable.log, vec![entry(1, 10), entry(4, 25)]);
    assert_eq!(n.stable.commit_index, 2);
    let log = n.stable.log.clone();
    assert!(matches!(
        append(&mut n, 5, 1, 1, vec![entry(5, 99)], 2),
        Rpc::AppendReply { success: false, .. }
    ));
    assert_eq!(n.stable.log, log);
    assert_eq!(n.stable.commit_index, 2);
}

#[test]
fn reboot_of_lagging_replica_recovers_across_bounded_batches() {
    let inherited = (1..=196).map(|id| entry(1, id)).collect::<Vec<_>>();
    let mut n = existing(1, 196, inherited);
    n.campaign();
    step_vote(&mut n, 2);
    step_vote(&mut n, 3);
    let mut peer = Raft::new(5, vec![1, 2, 3, 4, 5], Stable::default(), 9);
    let mut packet = n.packet(5);
    for _ in 0..10 {
        if let Rpc::AppendEntries { ref entries, .. } = packet {
            assert!(entries.len() <= MAX_BATCH);
        }
        let answer = peer.step(1, packet).remove(0).1;
        peer.take_dirty();
        let reply = n.step(5, answer);
        if peer.stable.log == n.stable.log {
            break;
        }
        packet = reply.into_iter().find(|(to, _)| *to == 5).unwrap().1;
    }
    assert_eq!(peer.stable.log, n.stable.log);
    assert_eq!(peer.stable.commit_index, 196);
}

#[test]
fn single_voter_elects_and_commits_without_waiting_for_network() {
    let mut n = Raft::new(99, vec![99], Stable::default(), 0);
    for _ in 0..20 {
        n.tick();
    }
    assert_eq!(n.role, Role::Leader);
    let (index, out) = n.propose(json!({"k":42})).unwrap();
    assert_eq!(n.stable.commit_index, index);
    assert!(out.is_empty());
    assert!(n.take_dirty());
}

#[test]
fn refuses_invalid_durable_state_and_junk_packets() {
    let bad = Stable {
        current_term: 1,
        log: vec![entry(5, 0)],
        ..Stable::default()
    };
    assert!(Raft::try_new(1, vec![1, 2], bad, 0).is_err());
    assert!(Raft::try_new(1, vec![1, 1], Stable::default(), 0).is_err());
    let mut n = existing(0, 0, vec![]);
    assert!(n
        .step(
            9,
            Rpc::RequestVote {
                term: 500,
                last_index: 0,
                last_term: 0
            }
        )
        .is_empty());
    assert!(n
        .step(
            2,
            Rpc::AppendEntries {
                term: 100,
                prev_index: u64::MAX,
                prev_term: 12,
                entries: vec![entry(99, 0)],
                leader_commit: 9
            }
        )
        .is_empty());
    assert_eq!(n.stable, Stable::default());
}

#[test]
fn replay_is_deterministic_and_exercises_failures() {
    let seed = 90;
    let report = simulation::run(seed).unwrap();
    let (recorded, events) = simulation::inspect(seed);
    assert_eq!(events, simulation::replay(seed).unwrap());
    assert_eq!(recorded.unwrap(), report);
    for kind in [
        "partition",
        "restart",
        "drop",
        "duplicate",
        "commit",
        "converged",
    ] {
        assert!(events.iter().any(|e| e.kind == kind), "missing {kind}");
    }
    assert!(report.committed_commands > 2);
    assert!(serde_json::to_vec(&events).unwrap().len() < 2 * 1024 * 1024);
    println!("seed {seed}: {report:?}; {} trace events", events.len());
}

#[test]
fn raft_schedule_smoke() {
    for seed in 0..64 {
        simulation::run(seed).unwrap();
    }
}

#[test]
#[ignore = "extended run: cargo test --release --lib raft_ten_thousand -- --ignored --nocapture"]
fn raft_ten_thousand() {
    schedule_range(10_000, false);
}

#[test]
#[ignore = "extended run: cargo test --release --lib raft_hundred_thousand -- --ignored --nocapture"]
fn raft_hundred_thousand() {
    schedule_range(100_000, false);
}

#[test]
#[ignore = "extended snapshot run: cargo test --release --lib raft_snapshot_hundred_thousand -- --ignored --nocapture"]
fn raft_snapshot_hundred_thousand() {
    schedule_range(100_000, true);
}

#[test]
fn compacted_schedule_smoke() {
    schedule_range(64, true);
}

fn schedule_range(count: u64, snapshots: bool) {
    let start = std::time::Instant::now();
    let mut totals = [0_u64; 13];
    for seed in 0..count {
        match simulation::run_with_snapshots(seed, snapshots) {
            Ok(report) => {
                for (sum, n) in totals.iter_mut().zip([
                    report.ticks,
                    report.deliveries,
                    report.drops,
                    report.duplicates,
                    report.crashes,
                    report.disk_failures,
                    report.elections,
                    report.proposals,
                    report.committed_commands,
                    report.reads_completed,
                    report.writes_completed,
                    report.compactions,
                    report.installations,
                ]) {
                    *sum += n;
                }
            }
            Err(error) => {
                let (_, events) = simulation::inspect_with_snapshots(seed, snapshots);
                let file = std::env::temp_dir().join(format!("titan-raft-seed-{seed}.json"));
                std::fs::write(&file, serde_json::to_vec(&events).unwrap()).unwrap();
                panic!("{error}; trace {file:?}");
            }
        }
    }
    if snapshots {
        assert!(totals[11] > 0 && totals[12] > 0);
        println!(
            "snapshots enabled: compactions={} installations={}",
            totals[11], totals[12]
        );
    }
    println!("Raft seeds 0..={} elapsed={:?}, ticks={} packets={} dropped={} duplicate={} crashes={} failed_fsync={} elections={} proposed={} committed={} completed_get={} completed_put={}",
        count-1,start.elapsed(),totals[0],totals[1],totals[2],totals[3],totals[4],totals[5],totals[6],totals[7],totals[8],totals[9],totals[10]);
}

#[test]
fn raft_wire_mutation_corpus() {
    // Deterministic byte-level mutations. Any accepted RPC must survive the
    // real decoder and step logic without regressing an already committed
    // prefix, trusting an out-of-membership sender, or panicking.
    let bases = [
        Rpc::RequestVote {
            term: 3,
            last_index: 1,
            last_term: 1,
        },
        Rpc::Vote {
            term: 3,
            granted: true,
        },
        Rpc::AppendEntries {
            term: 3,
            prev_index: 1,
            prev_term: 1,
            entries: vec![entry(2, 8), entry(3, 9)],
            leader_commit: 3,
        },
        Rpc::AppendReply {
            term: 3,
            prev_index: 1,
            success: true,
            index: 2,
        },
    ]
    .map(|m| serde_json::to_vec(&m).unwrap());
    let mut rng = Rng(2267);
    let mut decoded = 0;
    for trial in 0..8192 {
        let mut bytes = bases[trial % bases.len()].clone();
        for _ in 0..1 + rng.next() % 5 {
            if bytes.is_empty() {
                break;
            }
            let i = rng.next() as usize % bytes.len();
            match rng.next() % 5 {
                0 => bytes[i] ^= 1 << (rng.next() % 8),
                1 => bytes.truncate(i),
                2 => {
                    bytes.remove(i);
                }
                3 => bytes.insert(i, rng.next() as u8),
                _ => bytes[i] = b'0' + (rng.next() % 10) as u8,
            }
        }
        if let Ok(msg) = serde_json::from_slice::<Rpc>(&bytes) {
            decoded += 1;
            let mut n = existing(2, 1, vec![entry(1, 1)]);
            if trial % 3 != 0 {
                n.campaign();
            }
            if trial % 3 == 2 {
                step_vote(&mut n, 2);
                step_vote(&mut n, 3);
            }
            let before = n.stable.clone();
            assert!(n.step(6, msg.clone()).is_empty());
            assert_eq!(n.stable, before);
            let out = n.step(2, msg);
            assert!(n.stable.current_term >= before.current_term);
            assert!(n.stable.commit_index >= 1);
            assert_eq!(n.stable.log[0], entry(1, 1));
            n.stable.validate(&[1, 2, 3, 4, 5]).unwrap();
            for (_, reply) in out {
                let wire = serde_json::to_vec(&reply).unwrap();
                assert_eq!(serde_json::from_slice::<Rpc>(&wire).unwrap(), reply);
            }
        }
    }
    assert!(decoded > 0 && decoded < 8192);
    println!(
        "Raft RPC mutation corpus 8192: decoded={decoded}, rejected={}",
        8192 - decoded
    );
}

#[test]
fn log_batch_limits_include_large_command_catchup() {
    let mut n = existing(1, 0, vec![]);
    n.campaign();
    step_vote(&mut n, 2);
    step_vote(&mut n, 3);
    let value = Value::String("x".repeat(300 * 1024));
    n.propose(value.clone()).unwrap();
    n.propose(value.clone()).unwrap();
    if let Rpc::AppendEntries { entries, .. } = n.packet(2) {
        assert_eq!(entries.len(), 2); // election no-op and one large command
        assert_eq!(entries[1].command, value);
    } else {
        panic!("expected leader replication");
    }
}

fn snap_pair(size: usize) -> (Raft, Raft) {
    let mut leader = existing(2, 7, (1..=8).map(|id| entry(2, id)).collect());
    leader.campaign();
    step_vote(&mut leader, 2);
    step_vote(&mut leader, 3);
    leader.compact(7, vec![42; size]).unwrap();
    // Force a real append rejection before the first transfer.
    let mut lag = Raft::new(4, vec![1, 2, 3, 4, 5], Stable::default(), 9);
    let response = lag.step(1, leader.packet(4)).remove(0).1;
    let first = leader.step(4, response);
    assert!(matches!(first[0].1, Rpc::InstallSnapshot { offset: 0, .. }));
    lag.take_dirty();
    (leader, lag)
}

fn exchange(leader: &mut Raft, lag: &mut Raft) -> Rpc {
    let packet = leader.packet(lag.id);
    let frame = serde_json::to_vec(&packet).unwrap();
    assert!(frame.len() < 2 * 1024 * 1024);
    let ack = lag
        .step(leader.id, serde_json::from_slice(&frame).unwrap())
        .remove(0)
        .1;
    leader.step(lag.id, ack.clone());
    ack
}

#[test]
fn compacted_log_is_absolute_and_reboots_with_correct_election_tail() {
    let mut n = existing(
        3,
        3,
        vec![entry(1, 1), entry(2, 2), entry(3, 3), entry(3, 4)],
    );
    let before = n.stable.clone();
    assert!(n.compact(4, vec![4]).is_err());
    assert!(n.compact(0, vec![0]).is_err());
    assert!(n.compact(2, vec![]).is_err());
    assert_eq!(n.stable, before);
    n.compact(2, vec![1, 2]).unwrap();
    assert!(n.take_dirty());
    assert_eq!(n.stable.base_index(), 2);
    assert_eq!(n.stable.last_index(), 4);
    assert_eq!(n.stable.term_at(1), None);
    assert_eq!(n.stable.term_at(2), Some(2));
    assert_eq!(n.stable.entry(2), None);
    assert_eq!(n.stable.entry(3), Some(&entry(3, 3)));
    assert!(n.compact(2, vec![42]).is_err());
    assert!(matches!(
        append(&mut n, 4, 2, 2, vec![entry(4, 42)], 4),
        Rpc::AppendReply { success: false, .. }
    ));
    assert_eq!(n.stable.entry(3), Some(&entry(3, 3)));
    append(&mut n, 4, 3, 3, vec![entry(4, 5)], 4);
    assert_eq!(n.stable.entry(4), Some(&entry(4, 5)));
    n.compact(4, vec![1, 2, 3, 5]).unwrap();
    assert!(n.stable.log.is_empty());
    assert_eq!(n.stable.tail(), (4, 4));
    let mut reboot = Raft::new(1, vec![1, 2, 3, 4, 5], n.stable.clone(), 7);
    let vote = reboot.step(
        2,
        Rpc::RequestVote {
            term: 5,
            last_index: 500,
            last_term: 3,
        },
    );
    assert!(matches!(vote[0].1, Rpc::Vote { granted: false, .. }));
    let packets = reboot.campaign();
    assert!(matches!(
        packets[0].1,
        Rpc::RequestVote {
            last_term: 4,
            last_index: 4,
            ..
        }
    ));
    step_vote(&mut reboot, 2);
    step_vote(&mut reboot, 3);
    assert_eq!(reboot.propose(json!(6)).unwrap().0, 6);
    let mut bad = n.stable;
    bad.snapshot.as_mut().unwrap().digest[0] ^= 1;
    assert!(Raft::try_new(1, vec![1, 2, 3, 4, 5], bad, 7).is_err());
    assert!(Raft::try_new(
        1,
        vec![1],
        Stable {
            current_term: u64::MAX,
            ..Stable::default()
        },
        7
    )
    .is_err());
}

#[test]
fn snapshot_retry_duplicate_corruption_reboot_and_no_rollback() {
    let (mut leader, mut lag) = snap_pair(2 * 64 * 1024 + 15);
    let old = leader.packet(4);
    let first = exchange(&mut leader, &mut lag);
    assert!(!lag.take_dirty());
    assert_eq!(lag.stable.commit_index, 0);
    assert!(leader.step(4, first.clone()).is_empty());
    assert_eq!(leader.match_index[&4], 0);
    let second = leader.packet(4);
    assert_eq!(lag.step(1, old.clone())[0].1, first);
    assert_eq!(leader.packet(4), second);
    // Follower loses incomplete transfer: feedback restarts from zero.
    lag = Raft::new(4, vec![1, 2, 3, 4, 5], lag.stable.clone(), 11);
    assert!(matches!(
        exchange(&mut leader, &mut lag),
        Rpc::SnapshotAck {
            next: 0,
            installed: false,
            ..
        }
    ));
    assert_eq!(leader.packet(4), old);
    exchange(&mut leader, &mut lag);
    exchange(&mut leader, &mut lag);
    let mut broken = leader.packet(4);
    let Rpc::InstallSnapshot { ref mut bytes, .. } = broken else {
        panic!()
    };
    bytes[0] ^= 1;
    let error = lag.step(1, broken).remove(0).1;
    assert!(matches!(
        error,
        Rpc::SnapshotAck {
            installed: false,
            next: 0,
            ..
        }
    ));
    leader.step(4, error);
    assert_eq!(lag.stable.base_index(), 0);
    for _ in 0..2 {
        exchange(&mut leader, &mut lag);
    }
    // Final ack lost: a durable restart must confirm without reinstalling.
    let last = leader.packet(4);
    let final_ack = lag.step(1, last.clone()).remove(0).1;
    assert!(matches!(
        final_ack,
        Rpc::SnapshotAck {
            installed: true,
            ..
        }
    ));
    assert!(lag.take_dirty());
    assert_eq!(leader.match_index[&4], 0);
    assert_eq!(lag.stable.snapshot, leader.stable.snapshot);
    lag = Raft::new(4, vec![1, 2, 3, 4, 5], lag.stable.clone(), 19);
    assert_eq!(exchange(&mut leader, &mut lag), final_ack);
    assert!(!lag.take_dirty());
    assert_eq!(leader.match_index[&4], 7);
    exchange(&mut leader, &mut lag);
    assert_eq!(lag.stable.log, leader.stable.log);
    assert_eq!(lag.stable.last_index(), 9);
    // Advance commit, then redeliver the previous snapshot and an
    // obsolete append. Neither may disturb the current durable image.
    ack(&mut leader, 3, 8, 9, true);
    exchange(&mut leader, &mut lag);
    assert_eq!(lag.stable.commit_index, 9);
    lag.compact(9, vec![1, 2, 3]).unwrap();
    let before = lag.stable.clone();
    lag.step(1, last);
    lag.step(1, old);
    lag.step(
        1,
        Rpc::AppendEntries {
            term: 3,
            prev_index: 3,
            prev_term: 2,
            entries: vec![],
            leader_commit: 3,
        },
    );
    assert_eq!(lag.stable, before);
}

#[test]
fn install_snapshot_retains_only_a_matching_tail_and_binds_term_and_digest() {
    let (mut leader, _) = snap_pair(64);
    for term in [1, 2] {
        let log = (1..=9).map(|id| entry(term, id)).collect();
        let initial = Stable {
            current_term: 2,
            commit_index: 1,
            log,
            ..Stable::default()
        };
        let mut lag = Raft::new(4, vec![1, 2, 3, 4, 5], initial, 5);
        let done = lag.step(1, leader.packet(4)).remove(0).1;
        assert!(matches!(
            done,
            Rpc::SnapshotAck {
                installed: true,
                ..
            }
        ));
        assert_eq!(lag.stable.commit_index, 7);
        assert_eq!(lag.stable.last_index(), if term == 2 { 9 } else { 7 });
        assert_eq!(lag.stable.snapshot, leader.stable.snapshot);
        let mut wrong = done;
        if let Rpc::SnapshotAck { ref mut digest, .. } = wrong {
            digest[0] ^= 1;
        }
        assert!(leader.step(4, wrong).is_empty());
        assert_eq!(leader.match_index[&4], 0);
    }
    let old = leader.packet(4);
    let mut lag = Raft::new(
        4,
        vec![1, 2, 3, 4, 5],
        Stable {
            current_term: 7,
            ..Stable::default()
        },
        9,
    );
    assert!(matches!(
        lag.step(1, old)[0].1,
        Rpc::SnapshotAck {
            term: 7,
            installed: false,
            ..
        }
    ));
    assert_eq!(lag.stable.base_index(), 0);
}

#[test]
fn read_index_needs_current_term_commit_recognized_leader_and_fresh_round() {
    let mut n = existing(2, 1, vec![entry(1, 1)]);
    assert!(n.start_read(10).is_none());
    n.campaign();
    step_vote(&mut n, 2);
    step_vote(&mut n, 3);
    assert!(n.start_read(10).is_none());
    for peer in [2, 3] {
        ack(&mut n, peer, 1, 2, true);
    }
    n.compact(2, vec![42]).unwrap();
    let (fence, actions) = n.start_read(11).unwrap();
    assert_eq!(fence, 2);
    assert_eq!(actions.len(), 4);
    let mut follower = Raft::new(2, vec![1, 2, 3, 4, 5], Stable::default(), 5);
    let probe = actions[0].1.clone();
    assert!(matches!(
        follower.step(1, probe.clone())[0].1,
        Rpc::ReadAck {
            accepted: false,
            term: 3,
            context: 11
        }
    ));
    follower.step(1, n.packet(2));
    let answer = follower.step(1, probe.clone())[0].1.clone();
    assert!(matches!(
        answer,
        Rpc::ReadAck {
            accepted: true,
            term: 3,
            context: 11
        }
    ));
    assert!(matches!(
        follower.step(3, probe.clone())[0].1,
        Rpc::ReadAck {
            accepted: false,
            ..
        }
    ));
    let before = n.stable.clone();
    let matches = n.match_index.clone();
    for _ in 0..4 {
        n.step(2, answer.clone());
    }
    assert_eq!(n.stable, before);
    assert_eq!(n.match_index, matches);
    assert_ne!(probe, n.start_read(12).unwrap().1[0].1);
    follower.campaign();
    let stale = follower.step(1, probe).remove(0).1;
    assert!(matches!(
        stale,
        Rpc::ReadAck {
            accepted: false,
            term: 4,
            ..
        }
    ));
    n.step(2, stale);
    assert_eq!(n.role, Role::Follower);
    assert!(n.start_read(13).is_none());
}

#[test]
fn forward_probe_after_follower_compacts_a_known_match_seed_3394() {
    // At tick 158 in this schedule, n3 compacted to 9 while the
    // leader had only a confirmed match through 8. Its rejection
    // hinted 10. Until this regression was fixed the leader kept
    // resending prev=8 even during 292 fault-free ticks.
    let mut leader = existing(2, 9, (1..=12).map(|id| entry(2, id)).collect());
    leader.campaign();
    step_vote(&mut leader, 2);
    step_vote(&mut leader, 3);
    ack(&mut leader, 3, 12, 9, false);
    ack(&mut leader, 3, 0, 8, true);
    assert_eq!(leader.next_index[&3], 9);
    assert!(matches!(
        ack(&mut leader, 3, 8, 10, false)[0].1,
        Rpc::AppendEntries { prev_index: 9, .. }
    ));
    assert_eq!(leader.next_index[&3], 10);
    assert_eq!(leader.match_index[&3], 8);
    assert!(ack(&mut leader, 3, 8, 10, false).is_empty());
    assert_eq!(leader.stable.commit_index, 9);
    let r = simulation::run_with_snapshots(3394, true).unwrap();
    assert!(r.installations > 0 && r.compactions > 0);
    println!("snapshot regression seed=3394 ticks={}", r.ticks);
}
