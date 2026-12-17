use super::*;
use crate::node::{phase3_consistency as voters, tests::single};
use std::path::Path;
use tempfile::tempdir;
use tokio::time::timeout;

fn setup(dir: &Path, workers: usize, limit: usize) -> Node {
    let (cfg, network, _) = single(dir);
    let mut node = Node::open(&cfg, network).unwrap();
    node.parallel = Reads(Some(Box::new(Pool::new(workers, limit, 16 << 20).unwrap())));
    node.engine.enable_incremental();
    for _ in 0..25 {
        let a = node.raft.tick();
        node.flush(a).unwrap();
        if node.raft.role == Role::Leader {
            break;
        }
    }
    assert_eq!(node.raft.role, Role::Leader);
    write(&mut node, "CREATE TABLE t(id INT PRIMARY KEY,n INT)");
    write(&mut node, "INSERT INTO t VALUES(1,10),(2,20)");
    node
}

fn submit(n: &mut Node, command: Command) -> oneshot::Receiver<Value> {
    let (reply, rx) = oneshot::channel();
    n.client(Envelope {
        command,
        received: Instant::now(),
        reply,
    })
    .unwrap();
    rx
}

fn write(n: &mut Node, sql: &str) -> Value {
    let v = submit(n, Command::Sql(json!({"type":"sql","sql":sql})))
        .try_recv()
        .unwrap();
    assert_eq!(v["ok"], true, "{v}");
    v
}

fn query(n: &mut Node) -> oneshot::Receiver<Value> {
    submit(
        n,
        Command::Query(json!({"type":"sql","sql":"SELECT n FROM t WHERE id=1"})),
    )
}

async fn wait_started(n: &Node, target: usize) {
    let a = &n.parallel.0.as_ref().unwrap().activity;
    timeout(Duration::from_secs(2), async {
        while a.inside.load(Ordering::SeqCst) < target {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("did not enter executor");
}

async fn complete(n: &mut Node) {
    let msg = timeout(Duration::from_secs(2), n.parallel.next())
        .await
        .unwrap()
        .unwrap();
    n.finish_parallel(msg).unwrap();
}

#[tokio::test]
async fn two_in_scan_while_v3_write_and_checkpoint_complete_then_ack_read() {
    let dir = tempdir().unwrap();
    let mut n = setup(dir.path(), 2, 2);
    let a = n.parallel.0.as_ref().unwrap().activity.clone();
    a.hold.store(true, Ordering::SeqCst);
    let old = n.engine.applied_index();
    let left = query(&mut n);
    let right = query(&mut n);
    wait_started(&n, 2).await;
    assert_eq!(query(&mut n).try_recv().unwrap()["code"], "BUSY");
    let ack = write(&mut n, "UPDATE t SET n=n+7 WHERE id=1");
    assert_eq!(n.engine.stats()["last_local_apply"]["incremental"], true);
    assert_eq!(
        n.engine.stats()["last_local_apply"]["logical_image_bytes"],
        0
    );
    assert!(n.compact_applied().unwrap());
    n.engine.checkpoint().unwrap();
    assert_eq!(a.inside.load(Ordering::SeqCst), 2);
    a.hold.store(false, Ordering::SeqCst);
    complete(&mut n).await;
    complete(&mut n).await;
    for answer in [left, right] {
        let v = answer.await.unwrap();
        assert_eq!(v["index"], old);
        assert_eq!(v["result"]["rows"], json!([[10]]));
    }
    let fresh = query(&mut n);
    complete(&mut n).await;
    let v = fresh.await.unwrap();
    assert_eq!(v["index"], ack["index"]);
    assert_eq!(v["result"]["rows"], json!([[17]]));
    let s = n.parallel.status();
    assert_eq!(s["peak_active"], 2);
    assert_eq!(s["charged_bytes"], 0);
    assert_eq!(s["busy"], 1);
    assert_eq!(s["submitted"], 3);
    assert_eq!(s["completed"], 3);
}

#[tokio::test]
async fn timeout_receiver_cancellation_panic_and_reclamation() {
    let dir = tempdir().unwrap();
    let mut n = setup(dir.path(), 1, 2);
    let a = n.parallel.0.as_ref().unwrap().activity.clone();
    a.hold.store(true, Ordering::SeqCst);
    let mut timed = query(&mut n);
    wait_started(&n, 1).await;
    let dropped = query(&mut n);
    drop(dropped);
    n.parallel
        .0
        .as_mut()
        .unwrap()
        .pending
        .get_mut(&1)
        .unwrap()
        .received -= READ_TIMEOUT;
    n.read_tick().unwrap();
    assert_eq!(timed.try_recv().unwrap()["code"], "TIMEOUT");
    assert_eq!(
        n.parallel.len(),
        2,
        "cancelled reservations reclaimed too early"
    );
    assert_eq!(query(&mut n).try_recv().unwrap()["code"], "BUSY");
    complete(&mut n).await;
    complete(&mut n).await;
    a.hold.store(false, Ordering::SeqCst);
    a.panic_next.store(true, Ordering::SeqCst);
    let failed = query(&mut n);
    complete(&mut n).await;
    assert_eq!(failed.await.unwrap()["code"], "QUERY_WORKER_FAILED");
    let ok = query(&mut n);
    complete(&mut n).await;
    assert_eq!(ok.await.unwrap()["result"]["rows"], json!([[10]]));
    let s = n.parallel.status();
    for key in ["cancelled", "timed_out", "worker_failed", "busy"] {
        assert_eq!(s[key], 1, "{key}");
    }
    assert_eq!(s["charged_bytes"], 0);
    assert_eq!(s["outstanding"], 0);
}

#[tokio::test]
async fn quorum_required_then_replacement_invalidates_inflight_cut() {
    let dir = tempdir().unwrap();
    let (mut n, mut peers) = voters::ballot(dir.path());
    n.parallel = Reads(Some(Box::new(Pool::new(1, 2, 1 << 20).unwrap())));
    voters::commit_barrier(&mut n, &mut peers);
    for text in [
        "CREATE TABLE t(id INT PRIMARY KEY,n INT)",
        "INSERT INTO t VALUES(1,10)",
    ] {
        let ack = submit(&mut n, Command::Sql(json!({"type":"sql","sql":text})));
        voters::commit_barrier(&mut n, &mut peers);
        assert_eq!(ack.await.unwrap()["ok"], true);
    }
    let a = n.parallel.0.as_ref().unwrap().activity.clone();
    a.hold.store(true, Ordering::SeqCst);
    let mut result = query(&mut n);
    let ack = voters::probe(&n, &mut peers[0]);
    voters::receive(&mut n, 2, ack);
    assert_eq!(n.parallel.len(), 0, "minority capture");
    let ack = voters::probe(&n, &mut peers[1]);
    voters::receive(&mut n, 3, ack);
    wait_started(&n, 1).await;
    let (candidate, other) = peers.split_first_mut().unwrap();
    let old_term = n.raft.stable.current_term;
    for _ in 0..22 {
        let actions = candidate.tick();
        if candidate.role != Role::Candidate {
            continue;
        }
        for (id, rpc) in actions {
            if id == 1 {
                voters::receive(&mut n, candidate.id, rpc);
            } else {
                let peer = &mut other[id as usize - 3];
                let reply = peer.step(candidate.id, rpc).pop().unwrap().1;
                candidate.step(peer.id, reply);
            }
        }
        break;
    }
    assert_eq!(candidate.role, Role::Leader);
    assert_eq!(n.raft.role, Role::Follower);
    assert!(n.raft.stable.current_term > old_term);
    assert_eq!(result.try_recv().unwrap()["code"], "NOT_LEADER");
    complete(&mut n).await;
    assert_eq!(n.parallel.status()["stale"], 1);
    assert_eq!(n.parallel.len(), 0);
}

#[tokio::test]
async fn queued_completion_cannot_outlive_deadline_or_directory_lock() {
    let dir = tempdir().unwrap();
    let mut n = setup(dir.path(), 1, 1);
    let rx = query(&mut n);
    let done = timeout(Duration::from_secs(2), n.parallel.next())
        .await
        .unwrap()
        .unwrap();
    n.parallel
        .0
        .as_mut()
        .unwrap()
        .pending
        .get_mut(&1)
        .unwrap()
        .received -= READ_TIMEOUT;
    n.finish_parallel(done).unwrap();
    assert_eq!(rx.await.unwrap()["code"], "TIMEOUT");
    let a = n.parallel.0.as_ref().unwrap().activity.clone();
    a.hold.store(true, Ordering::SeqCst);
    let open = query(&mut n);
    wait_started(&n, 1).await;
    drop(n);
    assert!(open.await.is_err());
    assert_eq!(a.active.load(Ordering::SeqCst), 0);
    let (cfg, network, _) = single(dir.path());
    let reopened = Node::open(&cfg, network).unwrap();
    assert_eq!(
        reopened
            .engine
            .read_committed(&json!({"sql":"SELECT * FROM t WHERE id=1"}))
            .unwrap()["rows"],
        json!([[1, 10]])
    );
}

#[test]
fn memory_admission_and_explicit_transactions_never_cross_workers() {
    for (count, limit, bytes) in [
        (25, 32, 1 << 20),
        (1, 65, 1 << 20),
        (4, 1, 1 << 20),
        (1, 1, 1024),
        (1, 1, 65 << 20),
    ] {
        assert!(Pool::new(count, limit, bytes).is_err());
    }
    let dir = tempdir().unwrap();
    let mut n = setup(dir.path(), 1, 2);
    n.parallel = Reads(Some(Box::new(Pool::new(1, 2, 65536).unwrap())));
    assert_eq!(query(&mut n).try_recv().unwrap()["code"], "BUSY");
    assert_eq!(n.parallel.len(), 0);
    for property in [
        "tx",
        "request_id",
        "guarded_request",
        "guarded_request_id",
        "timeout_entries",
        "session",
    ] {
        let cmd = json!({"type":"sql","sql":"SELECT * FROM t WHERE id=1",property:"key"});
        assert!(n.engine.capture_indexed_read(&cmd).is_none(), "{property}");
    }
    let direct = submit(
        &mut n,
        Command::Query(json!({"type":"sql","sql":"SELECT count(*) FROM t"})),
    )
    .try_recv()
    .unwrap();
    assert_eq!(direct["result"]["rows"], json!([[2]]));
    assert_eq!(n.parallel.status()["fallback"], 1);
}
