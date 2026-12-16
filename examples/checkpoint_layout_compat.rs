//! Offline, native downgrade test for Unix. From the repository root:
//! cargo run --locked --release --example checkpoint_layout_compat -- PATH_TO_PR2_TITAN
//! The optional second argument pins the SHA-256 of a local rebuild at the
//! documented PR #2 merge, instead of the archived qualification executable.
//! No listening port, network client, real node directory or credentials.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::process::Command;
use tempfile::tempdir;
use titan::{storage::CheckpointBudget, storage::Store, tx::Engine};

const PR2_SHA256: &str = "68ba45aea68b4ea5b911667379510174f01b424d4d205d9987aa84edac763db6";
const SOURCE: &str = "66d36b17a2bf0ad0bb6eddb6fb05b9f48943743c";

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn inventory(dir: &Path) -> io::Result<BTreeMap<String, Value>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        assert!(entry.file_type()?.is_file());
        let meta = entry.metadata()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        files.insert(name, json!({
            "bytes":meta.len(), "sha256":digest(&fs::read(entry.path())?),
            "mtime_ns":meta.modified()?.duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        }));
    }
    Ok(files)
}

fn sql(text: &str) -> Value {
    json!({"type":"sql", "sql":text, "params":[]})
}

fn change(engine: &mut Engine, text: &str) -> io::Result<()> {
    let index = engine.applied_index() + 1;
    let mut command = sql(text);
    command["guarded_request"] = json!(true);
    command["request_id"] = json!(format!("r1.{index}.{index:032x}"));
    let result = engine.apply(index, &command)?.map_err(io::Error::other)?;
    assert_eq!(result["affected"], 1);
    Ok(())
}

fn probe(
    old: &Path,
    node: &Path,
    phase: &str,
    original: Engine,
    n: u64,
    generation: bool,
) -> io::Result<Engine> {
    let dir = node.join("engine");
    let expected = original.export_snapshot()?;
    drop(original);
    let before = inventory(&dir)?;
    let selector = fs::read(dir.join("titan.pages"))?;
    assert_eq!(selector.starts_with(b"TITGEN01"), generation);
    if generation {
        assert!(selector.len() < 4096);
    } else {
        assert!(selector.starts_with(b"TITP"));
    }
    // PR #2's own stopped-node command takes the node lock and calls
    // Engine::open. On a V3 engine this migration is a no-op, not an
    // unsupported-subcommand failure or a refusal of the SQL format.
    let output = Command::new(old)
        .arg("migrate-incremental")
        .arg("--data")
        .arg(node)
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    if generation {
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        // The legacy reader asks for a full metadata page. The much shorter
        // selector is not a valid legacy page. A different failure is not proof.
        assert!(stderr.contains("UnexpectedEof"), "{stderr}");
    } else {
        assert!(output.status.success(), "{stderr}");
    }
    let after = inventory(&dir)?;
    assert_eq!(before, after, "old binary modified the engine at {phase}");
    let reopened = Engine::open(&dir)?;
    let recovered = reopened.export_snapshot()?;
    assert_eq!(recovered, expected);
    let rows = reopened
        .read_committed(&sql("SELECT id,n FROM balances ORDER BY id"))
        .map_err(io::Error::other)?["rows"]
        .clone();
    assert_eq!(rows, json!([[1, n]]));
    let stats = reopened.stats();
    assert_eq!(stats["incremental_sql"], true);
    println!(
        "{}",
        json!({
            "phase":phase, "old_exit":output.status.code(), "old_stderr":stderr.trim(),
            "engine_before":before, "engine_after":after, "rows":rows,
            "before_snapshot_sha256":digest(&expected), "reopened_snapshot_sha256":digest(&recovered),
            "reopened_sequence":stats["storage"]["sequence"],
            "checkpoint_sequence":stats["storage"]["checkpoint_sequence"],
            "recovered_batches":stats["storage"]["recovered_batches"]
        })
    );
    Ok(reopened)
}

fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let old = fs::canonicalize(args.next().expect("expected path to PR #2 binary"))?;
    let sha = digest(&fs::read(&old)?);
    let pinned = args
        .next()
        .map(|s| s.into_string().expect("SHA must be ASCII"))
        .unwrap_or_else(|| PR2_SHA256.into());
    assert!(args.next().is_none(), "unexpected argument");
    assert_eq!(sha, pinned, "wrong historical binary");
    println!(
        "{}",
        json!({
            "legacy_source":SOURCE,"legacy_sha256":sha,"archived_pr2_binary":sha == PR2_SHA256,
            "probe_sha256":digest(&fs::read(std::env::current_exe()?)?),
            "legacy_command":"titan migrate-incremental --data TEMP_NODE",
            "platform":std::env::consts::OS
        })
    );
    let fixture = tempdir()?;
    let node = fixture.path().join("node");
    let dir = node.join("engine");
    let mut engine = Engine::open(&dir)?;
    engine
        .apply(
            1,
            &sql("CREATE TABLE balances(id INTEGER PRIMARY KEY, n INTEGER)"),
        )?
        .map_err(io::Error::other)?;
    change(&mut engine, "INSERT INTO balances VALUES (1, 10)")?;
    engine.migrate_incremental()?;
    engine.checkpoint()?;
    let mut engine = probe(&old, &node, "legacy_v3_pages", engine, 10, false)?;
    change(&mut engine, "UPDATE balances SET n=n+1 WHERE id=1")?;
    let mut engine = probe(&old, &node, "legacy_v3_pages_wal", engine, 11, false)?;
    let snap = engine.export_snapshot()?;
    engine.enable_checkpoint_generations()?;
    assert_eq!(engine.export_snapshot()?, snap);
    let mut engine = probe(&old, &node, "initial_generation", engine, 11, true)?;
    change(&mut engine, "UPDATE balances SET n=n+1 WHERE id=1")?;
    let capture = engine.begin_checkpoint_generation(CheckpointBudget::default())?;
    change(&mut engine, "UPDATE balances SET n=n+1 WHERE id=1")?;
    drop(capture);
    let mut engine = probe(&old, &node, "sealed_and_active", engine, 13, true)?;
    assert_eq!(engine.stats()["storage"]["recovered_batches"], 2);
    let prepared = engine
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    change(&mut engine, "UPDATE balances SET n=n+1 WHERE id=1")?;
    let published = engine.publish_checkpoint_generation(prepared)?;
    assert_eq!(published.retained_suffix_frames, 1);
    let engine = probe(&old, &node, "published_with_suffix", engine, 14, true)?;
    assert_eq!(engine.stats()["storage"]["recovered_batches"], 1);
    drop(engine);
    // Exercise the existing offline backup's physical capture step only.
    // No claim about backing up, restoring or starting a Raft group.
    drop(Store::open(node.join("raft"))?);
    let before = inventory(&dir)?;
    let check = Command::new("python3")
        .args([
            "-B",
            "-c",
            r#"
from pathlib import Path
import sys
from tools.phase3_backup import capture_group
root = Path(sys.argv[1])
repo = root / 'backup'
(repo / 'blocks').mkdir(parents=True)
try:
    capture_group(repo, {1: root / 'node'})
except ValueError as exc:
    if 'unexpected durable file checkpoint-' not in str(exc):
        raise
    print(str(exc))
else:
    raise RuntimeError('legacy backup accepted a generation without knowing its format')
"#,
        ])
        .arg(fixture.path())
        .output()?;
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    assert_eq!(inventory(&dir)?, before);
    println!(
        "{}",
        json!({"phase":"offline_capture_group_refusal",
            "reason":String::from_utf8_lossy(&check.stdout).trim(),
            "scope":"physical capture whitelist, one stopped local fixture; no backup compatibility claim"
        })
    );
    Ok(())
}
