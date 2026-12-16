//! Process-loss tests over the actual SQL state machine, isolated from running nodes.
//! A child creates its own private database and waits at a known acknowledgement;
//! its parent kills that process only. This is not a disk power-failure simulation.
use serde_json::{json, Value};
use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use titan::tx::Engine;

fn op(e: &mut Engine, sql: &str, tx: Option<&str>, id: &str) -> Value {
    let cmd = json!({"type":"sql","sql":sql,"tx":tx,"request_id":id});
    e.apply(e.applied_index() + 1, &cmd).unwrap().unwrap()
}

const INCREMENT: &str = "UPDATE wallets SET amount=amount+1 WHERE id=1";
const VIEW: &str = "SELECT amount FROM wallets ORDER BY id";
const SIGNAL: &str = "TITAN_BASELINE_KILL_CHILD";

fn parent_view(e: &Engine) -> Value {
    e.read_committed(&json!({"sql":VIEW})).unwrap()["rows"].clone()
}

fn run_child(mode: &str) {
    // Refuse to reuse a database path, even if an inherited env var was set.
    assert_eq!(fs::read_to_string("parent.guard").unwrap(), mode);
    assert!(matches!(
        mode,
        "wal" | "savepoint" | "commit" | "checkpoint"
    ));
    fs::create_dir("phase4_baseline.db").unwrap();
    let mut e = Engine::open("phase4_baseline.db").unwrap();
    op(
        &mut e,
        "CREATE TABLE wallets (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)",
        None,
        "schema",
    );
    op(
        &mut e,
        "INSERT INTO wallets VALUES (1, 50), (2, 50)",
        None,
        "insert",
    );
    e.checkpoint().unwrap();
    assert_eq!(op(&mut e, INCREMENT, None, "increment")["affected"], 1);
    if mode != "wal" {
        op(&mut e, "BEGIN", Some("transfer"), "begin");
        op(
            &mut e,
            "UPDATE wallets SET amount=amount-17 WHERE id=1",
            Some("transfer"),
            "debit",
        );
        op(&mut e, "SAVEPOINT debited", Some("transfer"), "save");
        op(
            &mut e,
            "UPDATE wallets SET amount=amount+17 WHERE id=2",
            Some("transfer"),
            "credit",
        );
        if mode != "savepoint" {
            assert_eq!(
                op(&mut e, "COMMIT", Some("transfer"), "commit")["status"],
                "COMMIT"
            );
        }
        if mode == "checkpoint" || mode == "savepoint" {
            e.checkpoint().unwrap();
        }
    }
    fs::write("ack.tmp", e.applied_index().to_string()).unwrap();
    fs::rename("ack.tmp", "ack").unwrap();
    std::thread::sleep(Duration::from_secs(60));
    panic!("parent missed its deadline: {}", e.applied_index())
}

#[test]
fn phase4_baseline_acknowledged_sql_survives_kill() {
    if let Ok(mode) = std::env::var(SIGNAL) {
        return run_child(&mode);
    }
    for mode in ["wal", "savepoint", "commit", "checkpoint"] {
        let d = tempdir().unwrap();
        let db_path = d.path().join("phase4_baseline.db");
        fs::write(d.path().join("parent.guard"), mode).unwrap();
        let mut writer = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "phase4_baseline_acknowledged_sql_survives_kill",
                "--nocapture",
            ])
            .env(SIGNAL, mode)
            .current_dir(d.path())
            .spawn()
            .unwrap();
        let start = Instant::now();
        let ack = d.path().join("ack");
        while !ack.exists() {
            if let Some(status) = writer.try_wait().unwrap() {
                panic!("writer exited before {mode} ack: {status}");
            }
            if start.elapsed() > Duration::from_secs(20) {
                let _ = writer.kill();
                let _ = writer.wait();
                panic!("timeout waiting for {mode} ack");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let lock_contended = Engine::open(&db_path).is_err();
        writer.kill().unwrap();
        let terminated = writer.wait().unwrap();
        assert!(!terminated.success());
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(terminated.signal(), Some(9));
        }
        assert!(lock_contended, "second writer opened an active database");
        let applied: u64 = fs::read_to_string(ack).unwrap().parse().unwrap();
        let expected = match mode {
            "wal" => 3,
            "savepoint" => 7,
            _ => 8,
        };
        assert_eq!(applied, expected);
        let mut e = Engine::open(&db_path).unwrap();
        assert_eq!(e.applied_index(), applied);
        let before = if mode == "wal" || mode == "savepoint" {
            json!([[51], [50]])
        } else {
            json!([[34], [67]])
        };
        assert_eq!(parent_view(&e), before);
        // Replay an additive command under a new stream index. Merely checking
        // the cached "affected" count would miss a duplicate increment.
        assert_eq!(op(&mut e, INCREMENT, None, "increment")["affected"], 1);
        assert_eq!(parent_view(&e), before);
        if mode == "savepoint" {
            assert_eq!(
                op(&mut e, VIEW, Some("transfer"), "private")["rows"],
                json!([[34], [67]])
            );
            op(&mut e, "ROLLBACK TO debited", Some("transfer"), "restore");
            assert_eq!(
                op(&mut e, VIEW, Some("transfer"), "intermediate")["rows"],
                json!([[34], [50]])
            );
            assert_eq!(parent_view(&e), before);
            op(
                &mut e,
                "UPDATE wallets SET amount=amount+17 WHERE id=2",
                Some("transfer"),
                "credit-again",
            );
            op(&mut e, "COMMIT", Some("transfer"), "commit");
        }
        let final_view = if mode == "wal" {
            json!([[51], [50]])
        } else {
            json!([[34], [67]])
        };
        assert_eq!(parent_view(&e), final_view);
        drop(e);
        let recovered = Engine::open(&db_path).unwrap();
        assert_eq!(parent_view(&recovered), final_view);
        println!(
            "P4_DURABILITY {}",
            json!({"mode":mode,"ack_index":applied,"post_kill_rows":before,
                "after_retry_and_reopen":final_view,"writer_excluded":lock_contended,"exit":terminated.to_string()})
        );
    }
}
