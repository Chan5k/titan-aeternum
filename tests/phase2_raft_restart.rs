//! Real process, filesystem and socket regression for the recovery ordering:
//! (1) catch up by installing a multi-chunk snapshot and a post-image tail;
//! (2) reopen exactly that journal with an older valid engine directory;
//! (3) require the same durable SQL rows and receipt accounting both times.
//! Only private temporary directories and ephemeral loopback ports are used.
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use titan::tx::Engine;

struct Cluster {
    addresses: Vec<SocketAddr>,
    children: Vec<Option<Child>>,
    dirs: tempfile::TempDir,
    token: String,
    peer: String,
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
impl Cluster {
    fn start(&mut self, i: usize) {
        assert!(self.children[i].is_none());
        let peers = self
            .addresses
            .iter()
            .enumerate()
            .map(|(pos, a)| format!("{}={a}", pos + 1))
            .collect::<Vec<_>>()
            .join(",");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_titan"));
        for (k, _) in std::env::vars_os() {
            if k.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("TITAN_")
            {
                cmd.env_remove(k);
            }
        }
        let proc = cmd
            .args(["--id", &(i + 1).to_string(), "--peers", &peers, "--data"])
            .arg(self.dirs.path().join(i.to_string()))
            .env("TITAN_TOKEN", &self.token)
            .env("TITAN_PEER_TOKEN", &self.peer)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.children[i] = Some(proc);
    }
    fn stop(&mut self, i: usize) {
        let mut proc = self.children[i].take().unwrap();
        proc.kill().unwrap();
        proc.wait().unwrap();
    }
    fn rpc(&self, i: usize, mut query: Value) -> Option<Value> {
        query["token"] = json!(self.token);
        let mut conn =
            TcpStream::connect_timeout(&self.addresses[i], Duration::from_secs(1)).ok()?;
        conn.set_read_timeout(Some(Duration::from_secs(6))).unwrap();
        conn.set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        writeln!(conn, "{query}").ok()?;
        let mut line = String::new();
        BufReader::new(conn).read_line(&mut line).ok()?;
        serde_json::from_str(&line).ok()
    }
    fn ok(&self, i: usize, cmd: Value) -> Value {
        let reply = self.rpc(i, cmd).expect("no reply");
        assert_eq!(reply["ok"], true, "{reply}");
        reply
    }
    fn status(&self, i: usize) -> Option<Value> {
        let reply = self.rpc(i, json!({"type":"status"}))?;
        reply.get("result").cloned()
    }
}

fn eventually<T>(mut f: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(result) = f() {
            return result;
        }
        assert!(Instant::now() < end, "cluster did not reach expected state");
        std::thread::sleep(Duration::from_millis(40));
    }
}

fn inspect_engine(path: &Path, index: u64, text: &str) {
    let db = Engine::open(path).unwrap();
    assert_eq!(db.applied_index(), index);
    assert_eq!(db.stats()["deduplicated"], 1);
    let result = db
        .read_committed(&json!({"sql":"SELECT id,note FROM caught ORDER BY id"}))
        .unwrap();
    assert_eq!(result["rows"].as_array().unwrap().len(), 2);
    assert_eq!(result["rows"][0][0], 1);
    assert_eq!(result["rows"][0][1].as_str().unwrap(), text);
    assert_eq!(result["rows"][1], json!([2, "after snapshot"]));
}

#[test]
fn three_process_snapshot_reinstalls_lagging_engine_before_replaying_tail() {
    let reservations = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    let mut cluster = Cluster {
        addresses: reservations
            .iter()
            .map(|l| l.local_addr().unwrap())
            .collect(),
        children: vec![None, None, None],
        dirs: tempfile::tempdir().unwrap(),
        token: format!("{:032x}", rand::random::<u128>()),
        peer: format!("{:032x}", rand::random::<u128>()),
    };
    drop(reservations);
    for i in 0..3 {
        cluster.start(i);
    }
    let leader =
        eventually(|| (0..3).find(|&i| cluster.status(i).is_some_and(|s| s["role"] == "leader")));
    let lag = (leader + 1) % 3;
    let create = cluster.ok(
        leader,
        json!({"type":"sql","sql":"CREATE TABLE caught (id INTEGER PRIMARY KEY, note TEXT)"}),
    );
    let before = create["index"].as_u64().unwrap();
    eventually(|| cluster.status(lag).filter(|s| s["applied_index"] == before));
    cluster.stop(lag);
    let dir = cluster.dirs.path().join(lag.to_string());
    let engine = dir.join("engine");
    // Preserve the actual, older projection. With no engine at restart the
    // normal startup path can replay the old journal on a clean store.
    fs::rename(&engine, dir.join("older-engine")).unwrap();
    let text = "TITAN-record:".repeat(12_000);
    let row = json!({"type":"sql","sql":"INSERT INTO caught VALUES (?,?)","params":[1,text],"request_id":"single-receipt"});
    let first = cluster.ok(leader, row.clone());
    let boundary = first["index"].as_u64().unwrap();
    assert!(boundary > before);
    cluster.ok(leader, json!({"type":"checkpoint"}));
    let status = cluster.status(leader).unwrap();
    assert_eq!(status["snapshot_index"], boundary);
    assert_eq!(status["retained_log_entries"], 0);
    let tail = cluster.ok(
        leader,
        json!({"type":"sql","sql":"INSERT INTO caught VALUES (2,'after snapshot')"}),
    );
    // Retry a pre-compaction request after the snapshot. Its receipt
    // must survive both transfer and recovery with a stale projection.
    let retried = cluster.ok(leader, row);
    let end = retried["index"].as_u64().unwrap();
    // Wall-clock step times belong only to the initial execution.
    // A cached receipt must carry every other field and no local timing.
    let mut expected = first["result"].clone();
    assert_eq!(expected["affected"], 1);
    let elapsed = expected["plan"][0]
        .as_object_mut()
        .unwrap()
        .remove("elapsed_us")
        .unwrap();
    assert!(elapsed.is_u64());
    assert!(retried["result"]["plan"][0].get("elapsed_us").is_none());
    assert_eq!(retried["result"], expected);
    assert_eq!(end, tail["index"].as_u64().unwrap() + 1);
    assert!(end > boundary);
    for pass in 0..2 {
        if pass == 1 {
            // Recreate the legal crash boundary: complete durable Raft
            // transaction but projection still behind that snapshot.
            fs::rename(&engine, dir.join("first-install")).unwrap();
            fs::rename(dir.join("older-engine"), &engine).unwrap();
        }
        cluster.start(lag);
        let status = eventually(|| {
            cluster
                .status(lag)
                .filter(|s| s["snapshot_index"] == boundary && s["applied_index"] == end)
        });
        assert_eq!(status["commit_index"], end);
        assert_eq!(status["retained_log_entries"], end - boundary);
        cluster.stop(lag);
        inspect_engine(&engine, end, &text);
        println!("verified pass={pass} before={before} boundary={boundary} end={end} payload_bytes={} deduplicated=1",text.len());
    }
}
