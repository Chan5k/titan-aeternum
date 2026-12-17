use super::*;
use std::path::Path;
use tempfile::tempdir;
use titan::raft::Entry;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;

const ADMIN: &str = "titan-test-admin-key";
const PEER: &str = "titan-test-peer-key";
const READER: &str = "titan-test-read-key";

pub(super) fn single(dir: &Path) -> (Config, Arc<Network>, mpsc::Receiver<Inbound>) {
    let cfg = Config {
        id: 1,
        peers: [(1, "127.0.0.1:9411".into())].into_iter().collect(),
        internal: false,
        bind: "127.0.0.1:9411".parse().unwrap(),
        data: dir.into(),
    };
    let keys = Credentials::new(ADMIN.into(), PEER.into(), Some(READER.into())).unwrap();
    let (tx, rx) = mpsc::channel(32);
    let net = Arc::new(Network::new(keys, tx, 1, false));
    (cfg, net, rx)
}

#[test]
fn replay_only_the_missing_committed_suffix() {
    // Simulate process loss after journal fsync, before the state machine applied entry #2.
    let dir = tempdir().unwrap();
    let (cfg, net, _) = single(dir.path());
    {
        let mut node = Node::open(&cfg, net.clone()).unwrap();
        assert!(
            Node::open(&cfg, net.clone()).is_err(),
            "competing owner acquired the same directory"
        );
        let s = &mut node.raft.stable;
        s.current_term = 1;
        s.log.push(Entry {
            term: 1,
            command: Value::Null,
        });
        s.log.push(Entry {
            term: 1,
            command: json!({"type":"sql","sql":"CREATE TABLE t (id INTEGER PRIMARY KEY)"}),
        });
        s.log.push(Entry {
            term: 1,
            command: json!({"type":"sql","sql":"INSERT INTO t VALUES (9)"}),
        });
        s.commit_index = 2;
        node.journal.persist(s).unwrap();
        node.engine.apply(1, &Value::Null).unwrap().unwrap();
    }
    {
        let n = Node::open(&cfg, net.clone()).unwrap();
        assert_eq!(n.engine.applied_index(), 2);
        assert_eq!(n.metrics.applied, 1);
        assert_eq!(n.engine.stats()["catalog"][0]["rows"], 0);
    }
    let n = Node::open(&cfg, net).unwrap();
    assert_eq!(n.engine.applied_index(), 2);
    assert_eq!(n.metrics.applied, 0);
}

async fn tcp(addr: std::net::SocketAddr, mut body: Value, secret: &str) -> Value {
    body["token"] = Value::from(secret);
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let mut frame = serde_json::to_vec(&body).unwrap();
    frame.push(b'\n');
    socket.write_all(&frame).await.unwrap();
    let mut line = Vec::new();
    BufReader::new(socket)
        .read_until(b'\n', &mut line)
        .await
        .unwrap();
    serde_json::from_slice(&line).unwrap()
}

#[tokio::test]
async fn real_tcp_fencing_permissions_durable_retry_and_reopen() {
    let dir = tempdir().unwrap();
    let (cfg, network, rx) = single(dir.path());
    let mut node = Node::open(&cfg, network.clone()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = tokio::spawn(network.clone().listen(listener));
    let body = async {
        let status = json!({"type":"status"});
        let create = json!({"type":"sql","sql":"CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)"});
        let query =
            json!({"type":"sql","sql":"SELECT balance FROM ledger WHERE id=?","params":[1]});
        assert_eq!(tcp(addr, create.clone(), ADMIN).await["code"], "NOT_LEADER");
        assert_eq!(
            tcp(addr, status.clone(), PEER).await["code"],
            "UNAUTHORIZED"
        );
        assert_eq!(
            tcp(addr, status.clone(), "wrong-secret").await["code"],
            "UNAUTHORIZED"
        );
        loop {
            if tcp(addr, status.clone(), ADMIN).await["result"]["role"] == "leader" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let created = tcp(addr, create, ADMIN).await;
        assert_eq!(created["ok"], true, "{created}");
        let insert = json!({"type":"sql","sql":"INSERT INTO ledger VALUES (?,?)","params":[1,500],"request_id":"r1"});
        assert_eq!(
            tcp(addr, insert.clone(), READER).await["code"],
            "UNAUTHORIZED"
        );
        assert_eq!(
            tcp(addr, json!({"type":"checkpoint"}), READER).await["code"],
            "UNAUTHORIZED"
        );
        assert_eq!(
            tcp(addr, json!({"type":"replay","seed":1}), READER).await["code"],
            "UNAUTHORIZED"
        );
        for _ in 0..2 {
            let ack = tcp(addr, insert.clone(), ADMIN).await;
            assert_eq!(ack["ok"], true, "{ack}");
        }
        let rows = tcp(addr, query, READER).await;
        assert_eq!(rows["result"]["rows"], json!([[500]]), "{rows}");
        let checkpoint = tcp(addr, json!({"type":"checkpoint"}), ADMIN).await;
        let final_status = tcp(addr, status, ADMIN).await;
        assert_eq!(final_status["result"]["engine"]["deduplicated"], 1);
        assert_eq!(final_status["result"]["applied_index"], rows["index"]);
        assert_eq!(checkpoint["result"]["commit_index"], rows["index"]);
        rows["index"].as_u64().unwrap()
    };
    let index = tokio::select! {
        r=node.drive(rx)=>panic!("actor stopped: {r:?}"),
        n=timeout(Duration::from_secs(8),body)=>n.unwrap(),
    };
    accept.abort();
    drop(node);
    let reopened = Node::open(&cfg, network).unwrap();
    assert_eq!(reopened.engine.applied_index(), index);
    assert_eq!(reopened.engine.stats()["catalog"][0]["rows"], 1);
}
