
// Operation Blackout, Stage 2. Registered only by this cfg(test) module.
#[tokio::test]
async fn blackout_serving_worker_deadline_reclaims_reservation_without_mutating_state() {
    use crate::node::Inbound;
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};

    async fn start_tcp(addr: std::net::SocketAddr) -> TcpStream {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        // This is the existing fixture's synthetic, reader-only key.
        let mut frame = serde_json::to_vec(&json!({
            "type":"query", "sql":"SELECT n FROM t WHERE id=?", "params":[1],
            "token":"titan-test-read-key"
        }))
        .unwrap();
        frame.push(b'\n');
        stream.write_all(&frame).await.unwrap();
        stream
    }

    async fn accept_query(node: &mut Node, inbox: &mut mpsc::Receiver<Inbound>) -> Instant {
        let inbound = timeout(Duration::from_secs(2), inbox.recv())
            .await
            .expect("authenticated SQL did not reach the actor")
            .unwrap();
        let Inbound::Client(envelope) = inbound else {
            panic!("expected client request in one-voter fixture");
        };
        assert!(matches!(&envelope.command, Command::Query(_)));
        let received = envelope.received;
        node.client(envelope).unwrap();
        received
    }

    async fn tcp_answer(stream: TcpStream) -> Value {
        let mut reply = Vec::new();
        let count = timeout(
            Duration::from_secs(2),
            BufReader::new(stream).read_until(b'\n', &mut reply),
        )
        .await
        .expect("no SQL response on the original connection")
        .unwrap();
        assert!(count > 0, "transport closed without a SQL response");
        serde_json::from_slice(&reply).unwrap()
    }

    fn frontier(n: &Node) -> (u64, u64, u64, u64) {
        (
            n.raft.stable.current_term,
            n.raft.stable.commit_index,
            n.engine.applied_index(),
            n.raft.stable.last_index(),
        )
    }

    async fn assert_cancel_done(n: &mut Node, ticket: u64) {
        // Peeking at the worker completion is non-destructive to accounting
        // until finish_parallel consumes it. Check the exact outcome as well.
        let done = timeout(Duration::from_secs(2), n.parallel.next())
            .await
            .expect("worker did not produce Done")
            .unwrap();
        assert_eq!(done.ticket.id, ticket);
        assert!(matches!(&done.outcome, Outcome::Cancelled));
        assert_eq!(n.parallel.status()["outstanding"], 1);
        assert!(n.parallel.status()["charged_bytes"].as_u64().unwrap() > 0);
        n.finish_parallel(done).unwrap();
        let reclaimed = n.parallel.status();
        for key in ["active", "outstanding", "charged_bytes"] {
            assert_eq!(reclaimed[key], 0, "{key}: {reclaimed}");
        }
    }

    let dir = tempdir().unwrap();
    let (cfg, network, mut inbox) = single(dir.path());
    let mut node = Node::open(&cfg, network.clone()).unwrap();
    node.parallel = Reads(Some(Box::new(Pool::new(1, 1, 16 << 20).unwrap())));
    node.engine.enable_incremental();
    for _ in 0..25 {
        let actions = node.raft.tick();
        node.flush(actions).unwrap();
        if node.raft.role == Role::Leader {
            break;
        }
    }
    assert_eq!(node.raft.role, Role::Leader);
    write(&mut node, "CREATE TABLE t(id INT PRIMARY KEY,n INT)");
    write(&mut node, "INSERT INTO t VALUES(1,10),(2,20)");
    let deadline = node.engine.applied_index() + 1;
    let seed = submit(
        &mut node,
        Command::Sql(json!({
            "type":"sql","sql":"UPDATE t SET n=n+7 WHERE id=1",
            "guarded_request":true,"request_id":format!("r1.{deadline}.{:032x}", 1)
        })),
    )
    .try_recv()
    .unwrap();
    assert_eq!(seed["ok"], true, "{seed}");
    assert_eq!(seed["result"]["affected"], 1);
    let initial_frontier = frontier(&node);
    let initial_snapshot = node.engine.export_snapshot().unwrap();
    let digest = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = tokio::spawn(network.clone().listen(listener));
    let activity = node.parallel.0.as_ref().unwrap().activity.clone();

    // Lane A: Authenticated TCP stays open. Production deadline, real worker
    // and expiry path; only actor dispatch and the first-row gate are test-driven.
    activity.hold.store(true, Ordering::SeqCst);
    let timed_client = start_tcp(addr).await;
    let received = accept_query(&mut node, &mut inbox).await;
    wait_started(&node, 1).await;
    let admitted_timeout = node.parallel.status();
    assert_eq!(admitted_timeout["submitted"], 1);
    assert_eq!(admitted_timeout["active"], 1);
    assert_eq!(admitted_timeout["outstanding"], 1);
    let timeout_charge = admitted_timeout["charged_bytes"].as_u64().unwrap();
    assert!(timeout_charge > 0);
    let production_deadline = received + READ_TIMEOUT;
    while Instant::now() < production_deadline {
        tokio::time::sleep_until(tokio::time::Instant::from_std(production_deadline)).await;
    }
    node.read_tick().unwrap();
    let expired = node.parallel.status();
    assert_eq!(expired["timed_out"], 1);
    assert_eq!(expired["cancelled"], 0);
    assert_eq!(expired["completed"], 0);
    assert_eq!(expired["outstanding"], 1);
    assert_eq!(expired["charged_bytes"], timeout_charge);
    assert_eq!(tcp_answer(timed_client).await, super::expired());
    assert_eq!(query(&mut node).try_recv().unwrap()["code"], "BUSY");
    assert_cancel_done(&mut node, 1).await;
    assert_eq!(frontier(&node), initial_frontier);
    assert_eq!(node.engine.export_snapshot().unwrap(), initial_snapshot);

    // Lane B: Precisely drop the internal actor response receiver after
    // capture; this is intentionally NOT presented as a disconnected client.
    let dropped = query(&mut node);
    wait_started(&node, 1).await;
    let admitted_cancel = node.parallel.status();
    assert_eq!(admitted_cancel["submitted"], 2);
    assert_eq!(admitted_cancel["active"], 1);
    let cancelled_charge = admitted_cancel["charged_bytes"].as_u64().unwrap();
    assert!(cancelled_charge > 0);
    drop(dropped);
    node.read_tick().unwrap();
    let cancelled = node.parallel.status();
    assert_eq!(cancelled["timed_out"], 1);
    assert_eq!(cancelled["cancelled"], 1);
    assert_eq!(cancelled["completed"], 1);
    assert_eq!(cancelled["outstanding"], 1);
    assert_eq!(cancelled["charged_bytes"], cancelled_charge);
    assert_cancel_done(&mut node, 2).await;
    activity.hold.store(false, Ordering::SeqCst);

    // Reuse the same capacity on the same actor and real TCP server.
    let retry = start_tcp(addr).await;
    accept_query(&mut node, &mut inbox).await;
    complete(&mut node).await;
    let answer = tcp_answer(retry).await;
    assert_eq!(answer["ok"], true, "{answer}");
    assert_eq!(answer["read_path"], "quorum");
    assert_eq!(answer["index"], initial_frontier.2);
    assert_eq!(answer["result"]["rows"], json!([[17]]));
    let drained = node.parallel.status();
    for (key, expected) in [
        ("workers", 1),
        ("limit", 1),
        ("active", 0),
        ("outstanding", 0),
        ("charged_bytes", 0),
        ("submitted", 3),
        ("completed", 3),
        ("fallback", 0),
        ("busy", 1),
        ("timed_out", 1),
        ("cancelled", 1),
        ("stale", 0),
        ("worker_failed", 0),
    ] {
        assert_eq!(drained[key], expected, "{key}: {drained}");
    }
    let final_snapshot = node.engine.export_snapshot().unwrap();
    assert_eq!(frontier(&node), initial_frontier);
    assert_eq!(final_snapshot, initial_snapshot);

    accept.abort();
    let _ = accept.await;
    drop(node);
    // Cold-open on-disk state without an election (and thus no new no-op).
    let reopened = Node::open(&cfg, network).unwrap();
    let reopened_snapshot = reopened.engine.export_snapshot().unwrap();
    assert_eq!(frontier(&reopened), initial_frontier);
    assert_eq!(reopened_snapshot, initial_snapshot);
    assert_eq!(
        reopened.engine
            .read_committed(&json!({"sql":"SELECT id,n FROM t ORDER BY id"}))
            .unwrap()["rows"],
        json!([[1, 17], [2, 20]])
    );

    println!(
        "BLACKOUT_WORKER {}",
        json!({
            "scope":"test_binary_single_voter_indexed_read",
            "transport":"authenticated_loopback_tcp_for_timeout_and_retry",
            "receiver_cancellation":"actor_oneshot_only",
            "deadline_ms":READ_TIMEOUT.as_millis() as u64,
            "timeout_charge_bytes":timeout_charge,
            "cancelled_charge_bytes":cancelled_charge,
            "pool":drained,
            "term":initial_frontier.0,
            "commit_index":initial_frontier.1,
            "applied_index":initial_frontier.2,
            "last_log_index":initial_frontier.3,
            "snapshot_before":digest(&initial_snapshot),
            "snapshot_after":digest(&final_snapshot),
            "snapshot_cold_reopen":digest(&reopened_snapshot),
        })
    );
}
