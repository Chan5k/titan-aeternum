//! Emit deterministic JSON to stdout. Never writes to a running cluster.
//! Example: cargo run --release --example raft_sim -- 90
use std::io::{self, Write};
use std::process::ExitCode;
use titan::raft::simulation::{inspect_with_snapshots, reduce_failure};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    let snapshots = args.peek().is_some_and(|s| s == "--snapshots");
    if snapshots {
        args.next();
    }
    let Some(seed) = args
        .next()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|_| args.next().is_none())
    else {
        eprintln!("Usage: raft_sim [--snapshots] <unsigned-seed>");
        return ExitCode::from(2);
    };
    let (result, events) = inspect_with_snapshots(seed, snapshots);
    let reduced = if result.is_err() && !snapshots {
        reduce_failure(seed)
    } else {
        None
    };
    let failed = result.is_err();
    let mut output = io::stdout().lock();
    let payload = serde_json::json!({"seed":seed, "snapshots":snapshots, "result":result, "events":events,"reduced_failure":reduced});
    if let Err(e) = serde_json::to_writer(&mut output, &payload) {
        eprintln!("Failed to serialize trace: {e}");
        return ExitCode::FAILURE;
    }
    if writeln!(output).is_err() || output.flush().is_err() || failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
