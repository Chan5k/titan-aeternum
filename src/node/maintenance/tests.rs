use super::*;
use crate::node::{tests::single, Command, Envelope, Role};
use std::path::Path;
use tempfile::tempdir;
use tokio::time::timeout;

fn settings(mode: &str, values: &[(&str, &str)]) -> io::Result<Policy> {
    Policy::parse(1, |name| {
        let key = name.strip_prefix("TITAN_CHECKPOINT_").unwrap();
        Ok(match key {
            "MODE" => Some(mode.into()),
            _ => values
                .iter()
                .find(|(k, _)| *k == key)
                .map(|p| p.1.to_string()),
        })
    })
}

fn node(dir: &Path, policy: Policy) -> Node {
    let (cfg, network, _) = single(dir);
    let mut node = Node::open(&cfg, network).unwrap();
    node.maintenance = Maintenance::open(policy, &mut node.engine).unwrap();
    for _ in 0..50 {
        let actions = node.raft.tick();
        node.flush(actions).unwrap();
        if node.raft.role == Role::Leader {
            return node;
        }
    }
    panic!("single voter never elected");
}

fn submit(n: &mut Node, sql: &str) -> Value {
    let (reply, mut rx) = oneshot::channel();
    n.client(Envelope {
        command: Command::Sql(json!({"type":"sql","sql":sql})),
        reply,
        received: Instant::now(),
    })
    .unwrap();
    rx.try_recv().unwrap()
}

async fn message(n: &mut Node) -> Completion {
    timeout(Duration::from_secs(8), n.maintenance.next())
        .await
        .unwrap()
        .unwrap()
}

async fn receive(n: &mut Node) {
    let msg = message(n).await;
    n.finish_maintenance(msg).unwrap();
}

#[test]
fn config_rejects_bad_modes_limits_and_overflow() {
    assert!(settings("Background", &[]).is_err());
    for (key, value) in [
        ("MAX_WORKERS", "2"),
        ("RETIRE_LIMIT", "0"),
        ("MAX_SUFFIX_BYTES", "-1"),
        ("MAX_STAGING_BYTES", "18446744073709551616"),
        ("RETRY_MS", "0"),
        ("MAX_DEBT_BYTES", "1"),
        ("ALLOW_MIGRATION", "true"),
    ] {
        assert!(settings("background", &[(key, value)]).is_err(), "{key}");
    }
    let defaults = Policy::parse(1, |_| Ok(None)).unwrap();
    assert_eq!(defaults.mode, Mode::Legacy);
    assert_eq!(defaults.threshold, 132 << 20);
}

#[test]
fn default_and_comparator_never_downgrade_or_silently_migrate() {
    let tmp = tempdir().unwrap();
    let mut engine = Engine::open(tmp.path()).unwrap();
    engine.apply(1, &Value::Null).unwrap().unwrap();
    let reference = engine.export_snapshot().unwrap();
    assert!(Maintenance::open(settings("background", &[]).unwrap(), &mut engine).is_err());
    assert!(!engine.checkpoint_status().generations_enabled);
    settings("generation-sync", &[("ALLOW_MIGRATION", "1")])
        .unwrap()
        .configure(&mut engine)
        .unwrap();
    drop(engine);
    let comparator = settings("legacy-sync", &[]).unwrap();
    assert!(comparator.preflight(tmp.path()).is_err());
    let mut engine = Engine::open(tmp.path()).unwrap();
    assert!(comparator.configure(&mut engine).is_err());
    let m = Maintenance::open(settings("legacy", &[]).unwrap(), &mut engine).unwrap();
    assert!(!m.has_worker());
    assert!(engine.checkpoint_status().generations_enabled);
    assert_eq!(engine.export_snapshot().unwrap(), reference);
}

#[tokio::test]
async fn stale_completion_after_snapshot_install_does_not_select_an_old_cut() {
    let target = tempdir().unwrap();
    let source = tempdir().unwrap();
    let mut n = node(target.path(), settings("background", &[]).unwrap());
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    assert_eq!(n.engine_checkpoint().unwrap()["result"]["completed"], false);
    // Receive the real immutable output but do not deliver it to the actor yet.
    let ready = message(&mut n).await;
    assert!(matches!(&ready.output, Output::Built(Ok(_))));
    // A donor with the same committed prefix compacts a newer snapshot;
    // exercise the real restore path, not a direct call to cancel().
    let mut donor = node(source.path(), settings("legacy", &[]).unwrap());
    assert_eq!(
        submit(&mut donor, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    assert_eq!(submit(&mut donor, "INSERT INTO t VALUES (9)")["ok"], true);
    assert!(donor.compact_applied().unwrap());
    let expected = donor.engine.export_snapshot().unwrap();
    n.raft.stable = donor.raft.stable.clone();
    n.journal.persist(&n.raft.stable).unwrap();
    n.restore_snapshot().unwrap();
    assert_eq!(n.maintenance.phase, Phase::Cancelling);
    let checkpoint = n.engine.checkpoint_status().checkpoint_sequence;
    n.finish_maintenance(ready).unwrap();
    assert_eq!(n.maintenance.phase, Phase::Retiring);
    assert_eq!(n.engine_checkpoint().unwrap()["code"], "MAINTENANCE_BUSY");
    receive(&mut n).await;
    assert_eq!(n.maintenance.cancelled, 1);
    assert_eq!(n.maintenance.retired, 1);
    assert_eq!(n.maintenance.published, 0);
    assert_eq!(n.engine.checkpoint_status().checkpoint_sequence, checkpoint);
    assert_eq!(n.engine.export_snapshot().unwrap(), expected);
    drop(n);
    let reopened = Engine::open(target.path().join("engine")).unwrap();
    assert_eq!(reopened.export_snapshot().unwrap(), expected);
}

#[tokio::test]
async fn actor_acks_manual_only_after_retirement_with_original_indices_and_suffix() {
    let dir = tempdir().unwrap();
    let mut n = node(dir.path(), settings("background", &[]).unwrap());
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    let cut = n.engine.applied_index();
    let (reply, mut rx) = oneshot::channel();
    n.manual_checkpoint(reply).unwrap();
    assert_eq!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let ready = message(&mut n).await;
    assert_eq!(submit(&mut n, "INSERT INTO t VALUES (1)")["ok"], true);
    let reference = n.engine.export_snapshot().unwrap();
    let (reply, mut busy) = oneshot::channel();
    n.manual_checkpoint(reply).unwrap();
    assert_eq!(busy.try_recv().unwrap()["code"], "MAINTENANCE_BUSY");
    n.finish_maintenance(ready).unwrap();
    assert_eq!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(n.maintenance_status()["retirement_count"], 1);
    assert_eq!(n.maintenance_status()["selector_commits"], 1);
    assert_eq!(n.maintenance_status()["published"], 0);
    assert_eq!(n.engine_checkpoint().unwrap()["code"], "MAINTENANCE_BUSY");
    receive(&mut n).await;
    let ack = rx.try_recv().unwrap();
    assert_eq!(ack["result"]["applied_index"], cut);
    assert_eq!(ack["result"]["commit_index"], cut);
    assert_eq!(n.maintenance_status()["last"]["retained_suffix_frames"], 1);
    assert_eq!(n.maintenance_status()["retirement_count"], 0);
    assert_eq!(n.engine.export_snapshot().unwrap(), reference);
    drop(n);
    let (cfg, net, _) = single(dir.path());
    let reopened = Node::open(&cfg, net).unwrap();
    assert_eq!(reopened.engine.export_snapshot().unwrap(), reference);
    assert!(reopened.engine.checkpoint_status().generations_enabled);
}

#[tokio::test]
async fn automatic_threshold_and_suffix_budget_refusal_leave_committed_state_healthy() {
    let dir = tempdir().unwrap();
    let mut n = node(
        dir.path(),
        settings(
            "background",
            &[("THRESHOLD_BYTES", "1"), ("MAX_SUFFIX_BYTES", "0")],
        )
        .unwrap(),
    );
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    n.maintenance.tick(&mut n.engine).unwrap();
    assert_eq!(n.maintenance.captures, 1);
    let ready = message(&mut n).await;
    assert_eq!(submit(&mut n, "INSERT INTO t VALUES (7)")["ok"], true);
    n.finish_maintenance(ready).unwrap();
    receive(&mut n).await;
    assert_eq!(n.maintenance.refused, 1);
    assert_eq!(n.maintenance.retired, 1);
    assert_eq!(n.maintenance.published, 0);
    assert_eq!(n.maintenance_status()["state"], "retry");
    assert_eq!(submit(&mut n, "INSERT INTO t VALUES (8)")["ok"], true);
    let expected = n.engine.export_snapshot().unwrap();
    drop(n);
    assert_eq!(
        Engine::open(dir.path().join("engine"))
            .unwrap()
            .export_snapshot()
            .unwrap(),
        expected
    );
}

#[test]
fn admission_controls_gate_capture_and_new_proposals_not_committed_application() {
    let dir = tempdir().unwrap();
    let mut n = node(
        dir.path(),
        settings(
            "background",
            &[
                ("RETIRE_BYTES", "1"),
                ("MAX_DEBT_BYTES", "1"),
                ("THRESHOLD_BYTES", "1"),
            ],
        )
        .unwrap(),
    );
    // The election's committed no-op must apply regardless of the watermark.
    assert!(n.engine.applied_index() > 0);
    assert_eq!(n.engine.applied_index(), n.raft.stable.commit_index);
    let last = n.raft.stable.last_index();
    let refused = submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    assert_eq!(refused["code"], "BUSY");
    assert_eq!(refused["reason"], "MAINTENANCE_DEBT");
    assert_eq!(refused["proposed"], false);
    assert_eq!(n.raft.stable.last_index(), last);
    let (reply, mut rejected) = oneshot::channel();
    n.manual_checkpoint(reply).unwrap();
    assert_eq!(rejected.try_recv().unwrap()["code"], "MAINTENANCE_FAILED");
    assert_eq!(n.raft.stable.base_index(), 0);
    assert_eq!(n.engine_checkpoint().unwrap()["code"], "MAINTENANCE_BUSY");
    assert_eq!(n.maintenance.refused, 1);
    assert_eq!(n.maintenance.captures, 0);
    assert_eq!(n.maintenance.admission_refusals, 1);
    assert!(!n.engine.checkpoint_status().poisoned);
}

fn staging(dir: &Path) -> std::path::PathBuf {
    std::fs::read_dir(dir.join("engine"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|s| s == "staging"))
        .unwrap()
}

#[tokio::test]
async fn unsent_prepared_output_retains_ownership_until_shutdown() {
    let dir = tempdir().unwrap();
    let mut n = node(dir.path(), settings("background", &[]).unwrap());
    assert_eq!(n.engine_checkpoint().unwrap()["result"]["completed"], false);
    let mut msg = message(&mut n).await;
    assert!(matches!(msg.output, Output::Built(Ok(_))));
    let path = staging(dir.path());
    msg.id += 1;
    assert!(n.finish_maintenance(msg).is_err());
    assert!(path.exists());
    assert!(n.maintenance.stranded.is_some());
    tokio::task::spawn_blocking(move || drop(n)).await.unwrap();
    assert!(!path.exists());
}

#[tokio::test]
async fn unverifiable_staging_cleanup_halts_further_rotations() {
    let dir = tempdir().unwrap();
    let mut n = node(dir.path(), settings("background", &[]).unwrap());
    assert_eq!(n.engine_checkpoint().unwrap()["result"]["completed"], false);
    let msg = message(&mut n).await;
    let path = staging(dir.path());
    // Swap only the unselected staged file in a private temporary directory.
    std::fs::rename(&path, dir.path().join("detached")).unwrap();
    std::fs::write(&path, b"foreign").unwrap();
    n.maintenance.cancel(&mut n.engine).unwrap();
    n.finish_maintenance(msg).unwrap();
    receive(&mut n).await;
    assert_eq!(std::fs::read(&path).unwrap(), b"foreign");
    assert_eq!(n.maintenance_status()["blocked_reason"], "cleanup_pending");
    assert_eq!(n.maintenance_status()["state"], "blocked");
    assert_eq!(
        n.engine_checkpoint().unwrap()["code"],
        "MAINTENANCE_BLOCKED"
    );
    assert_eq!(n.maintenance.captures, 1);
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
}

#[test]
fn repeated_refusals_stop_scheduling_instead_of_spinning() {
    let dir = tempdir().unwrap();
    let mut n = node(
        dir.path(),
        settings("background", &[("RETIRE_BYTES", "1"), ("RETRY_MS", "1")]).unwrap(),
    );
    for _ in 0..MAX_CONSECUTIVE_FAILURES {
        assert_eq!(n.engine_checkpoint().unwrap()["code"], "MAINTENANCE_FAILED");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(n.maintenance_status()["blocked_reason"], "repeated_failure");
    assert_eq!(
        n.engine_checkpoint().unwrap()["code"],
        "MAINTENANCE_BLOCKED"
    );
    assert_eq!(n.maintenance.captures, 0);
}

#[test]
fn legacy_policy_on_a_generation_store_coordinates_both_checkpoint_paths() {
    let dir = tempdir().unwrap();
    let mut n = node(dir.path(), settings("generation-sync", &[]).unwrap());
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    // Equivalent to dropping the opt-in environment on a later start.
    let mut fallback = settings("legacy", &[]).unwrap();
    fallback.threshold = 1;
    n.maintenance = Maintenance::open(fallback, &mut n.engine).unwrap();
    assert_eq!(n.maintenance_status()["mode"], "legacy");
    assert_eq!(n.maintenance_status()["execution"], "inline-generation");
    assert_eq!(n.maintenance_status()["worker_count"], 0);
    assert_eq!(
        n.engine_checkpoint().unwrap()["code"],
        "MAINTENANCE_DISABLED"
    );

    assert!(n.maintenance.tick(&mut n.engine).unwrap());
    let done = n.maintenance_status();
    assert_eq!(done["selector_commits"], 1);
    assert_eq!(done["published"], 1);
    assert_eq!(done["debt_bytes"], 0);
    assert_eq!(done["cleanup_pending"], false);

    assert_eq!(submit(&mut n, "INSERT INTO t VALUES (1)")["ok"], true);
    let (reply, mut rx) = oneshot::channel();
    n.manual_checkpoint(reply).unwrap();
    assert_eq!(rx.try_recv().unwrap()["ok"], true);
    let done = n.maintenance_status();
    assert_eq!(done["selector_commits"], 2);
    assert_eq!(done["published"], 2);
    assert_eq!(done["debt_bytes"], 0);
}

#[test]
fn sticky_cleanup_stops_legacy_policy_before_checkpoint_side_effects() {
    let dir = tempdir().unwrap();
    let mut n = node(dir.path(), settings("generation-sync", &[]).unwrap());
    assert_eq!(
        submit(&mut n, "CREATE TABLE t (id INTEGER PRIMARY KEY)")["ok"],
        true
    );
    let mut fallback = settings("legacy", &[]).unwrap();
    fallback.threshold = 1;
    let engine = dir.path().join("engine");
    let selector = std::fs::read(engine.join("titan.pages")).unwrap();
    // A non-regular orphan in a reserved namespace blocks verified
    // startup reclamation. It is not part of selected Engine state.
    let orphan = engine.join("checkpoint-000000000000ffff.staging");
    std::fs::create_dir(&orphan).unwrap();
    drop(n);
    let (cfg, net, _) = single(dir.path());
    let mut n = Node::open(&cfg, net).unwrap();
    n.maintenance = Maintenance::open(fallback, &mut n.engine).unwrap();
    assert!(n.engine.checkpoint_status().cleanup_pending);
    assert_eq!(n.maintenance_status()["state"], "blocked");
    for _ in 0..50 {
        let actions = n.raft.tick();
        n.flush(actions).unwrap();
        if n.raft.role == Role::Leader {
            break;
        }
    }
    assert_eq!(n.raft.role, Role::Leader);
    assert_eq!(submit(&mut n, "INSERT INTO t VALUES (8)")["ok"], true);
    let applied = n.engine.applied_index();
    let base = n.raft.stable.base_index();
    assert!(applied > base);
    let (reply, mut rx) = oneshot::channel();
    n.manual_checkpoint(reply).unwrap();
    assert_eq!(rx.try_recv().unwrap()["code"], "MAINTENANCE_BLOCKED");
    assert_eq!(n.raft.stable.base_index(), base);
    assert!(!n.maintenance.tick(&mut n.engine).unwrap());
    let status = n.maintenance_status();
    assert_eq!(status["captures"], 0);
    assert_eq!(status["cleanup_pending"], true);
    assert_eq!(status["poisoned"], false);
    assert_eq!(status["blocked_reason"], "cleanup_pending");
    assert_eq!(std::fs::read(engine.join("titan.pages")).unwrap(), selector);
    assert_eq!(n.engine.applied_index(), applied);
}
