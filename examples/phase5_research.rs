//! Fixed native entry point for the Phase V research workspace.
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Read};
use std::path::PathBuf;
use titan::phase5_kernel;
use titan::phase5_temporal::{TemporalEntry, TemporalStore};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Status,
    Correct {
        key: String,
        valid_from: i64,
        valid_to: i64,
        value: String,
    },
    Query {
        key: String,
        valid_at: i64,
        as_of: Option<u64>,
    },
    History {
        key: String,
    },
    Scenario,
    Kernel,
}

const REQUEST_CAP: u64 = 32 * 1024;
const RESEARCH_REVISION_LIMIT: u64 = 8192;
const KEY_LIMIT: usize = 96;
const VALUE_LIMIT: usize = 1024;

fn wrap(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn validate_key(key: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > KEY_LIMIT {
        return Err("Key must be between 1 and 96 UTF-8 bytes.".to_owned());
    }
    Ok(())
}

fn entry(e: TemporalEntry) -> Result<Value, String> {
    let v = String::from_utf8(e.value).map_err(wrap)?;
    Ok(json!({
        "revision":e.revision,"valid_from":e.valid_from,"valid_to":e.valid_to,"value":v
    }))
}

fn location() -> Result<PathBuf, String> {
    let base =
        PathBuf::from(std::env::var_os("HOME").ok_or("Linux home directory is unavailable.")?);
    if !base.is_absolute() {
        return Err("Linux home directory is unavailable.".to_owned());
    }
    Ok(base.join(".local/share/titan-phase5-temporal-research"))
}

fn private_lab(label: &str) -> Result<tempfile::TempDir, String> {
    let path = location()?;
    let home = path
        .ancestors()
        .nth(3)
        .ok_or("Linux home directory is unavailable.")?;
    tempfile::Builder::new()
        .prefix(label)
        .tempdir_in(home)
        .map_err(wrap)
}

fn scheduled_history() -> Result<Value, String> {
    let area = private_lab("aeternum-kernel-lab-")?;
    let db = TemporalStore::open(area.path()).map_err(wrap)?;
    let mut before = Vec::new();
    for i in 0..16u32 {
        let key = i.to_be_bytes();
        before.push(db.correct(&key, 0, 20, &i.to_be_bytes()).map_err(wrap)?);
        db.correct(&key, 5, 10, &(i + 100).to_be_bytes())
            .map_err(wrap)?;
    }
    drop(db);
    let reopened = TemporalStore::open(area.path()).map_err(wrap)?;
    let expected = (0..64u32)
        .map(|i| i64::from(i % 16 + if i % 2 == 0 { 0 } else { 100 }))
        .sum::<i64>();
    let trace = phase5_kernel::run_with_reads(64, |index| {
        let key = (index % 16).to_be_bytes();
        let as_of = (index % 2 == 0).then(|| before[(index % 16) as usize]);
        let observed = reopened
            .lookup(&key, 7, as_of)
            .map_err(wrap)?
            .entry
            .ok_or("Missing scheduled record")?;
        let n = u32::from_be_bytes(
            observed
                .value
                .try_into()
                .map_err(|_| "Invalid scheduled value length")?,
        );
        Ok(i64::from(n))
    })?;
    if trace.foreground_sum != expected || trace.foreground_reads != 64 || !trace.results_match {
        return Err("The executed workload did not match the independent scalar result.".into());
    }
    Ok(
        json!({"scope":"cooperative scheduling of 64 real historical reads after reopen alongside bounded native background tasks",
              "expected_foreground_sum":expected,"report":trace}),
    )
}

fn scenario() -> Result<Value, String> {
    let area = private_lab("aeternum-temporal-lab-")?;
    let store = TemporalStore::open(area.path()).map_err(wrap)?;
    let key = b"contract:silver";
    let original = store.correct(key, 0, 20, b"100").map_err(wrap)?;
    let adjustment = store.correct(key, 5, 10, b"125").map_err(wrap)?;
    let backfill = store.correct(key, 0, 4, b"110").map_err(wrap)?;
    if !(original < adjustment && adjustment < backfill) {
        return Err("Commit ordering did not match the scenario.".into());
    }
    drop(store);
    let reopened = TemporalStore::open(area.path()).map_err(wrap)?;
    let cases: [(i64, Option<u64>, Option<&str>); 6] = [
        (7, Some(original), Some("100")),
        (7, Some(adjustment), Some("125")),
        (1, Some(adjustment), Some("100")),
        (1, None, Some("110")),
        (4, None, Some("100")),
        (20, None, None),
    ];
    let mut observed = Vec::new();
    for (valid_at, as_of, expected) in cases {
        let q = reopened.lookup(key, valid_at, as_of).map_err(wrap)?;
        let observed_entry = q.entry.map(entry).transpose()?;
        let actual = observed_entry
            .as_ref()
            .and_then(|v| v.get("value"))
            .and_then(Value::as_str);
        if actual != expected {
            return Err(format!(
                "Temporal witness differs at time {valid_at} and revision {as_of:?}."
            ));
        }
        observed.push(json!({"valid_at":valid_at,"as_of":q.as_of,"entry":observed_entry}));
    }
    let projection = reopened.reconstruct(7, Some(original)).map_err(wrap)?;
    if projection.rows.len() != 1
        || projection.rows[0].0 != key
        || projection.rows[0].1.value != b"100"
    {
        return Err(
            "Independent append-log reconstruction did not match the as-of index lookup.".into(),
        );
    }
    Ok(
        json!({"scope":"disposable single-engine bitemporal record test", "record":"contract:silver",
              "watermark":reopened.watermark().map_err(wrap)?, "checks":observed,"verified_after_reopen":true,"reconstruction_matches":true}),
    )
}

fn execute(request: Request) -> Result<Value, String> {
    if matches!(request, Request::Scenario) {
        return scenario();
    }
    if matches!(request, Request::Kernel) {
        return scheduled_history();
    }
    let store = TemporalStore::open(location()?).map_err(wrap)?;
    match request {
        Request::Status => Ok(json!({
            "scope":"single-engine bitemporal records; separate from SQL and Raft",
            "watermark":store.watermark().map_err(wrap)?,"revision_limit":RESEARCH_REVISION_LIMIT
        })),
        Request::Correct {
            key,
            valid_from,
            valid_to,
            value,
        } => {
            validate_key(&key)?;
            if value.len() > VALUE_LIMIT {
                return Err("Value must be at most 1,024 UTF-8 bytes.".into());
            }
            if valid_from >= valid_to {
                return Err("The interval must have a start before its exclusive end.".into());
            }
            if store.watermark().map_err(wrap)? >= RESEARCH_REVISION_LIMIT {
                return Err("The research sandbox revision budget is full.".into());
            }
            let rev = store
                .correct(key.as_bytes(), valid_from, valid_to, value.as_bytes())
                .map_err(wrap)?;
            Ok(json!({"revision":rev,"key":key,"valid_from":valid_from,"valid_to":valid_to}))
        }
        Request::Query {
            key,
            valid_at,
            as_of,
        } => {
            validate_key(&key)?;
            let q = store
                .lookup(key.as_bytes(), valid_at, as_of)
                .map_err(wrap)?;
            Ok(
                json!({"key":key,"valid_at":valid_at,"as_of":q.as_of,"watermark":q.watermark,
                      "entry":q.entry.map(entry).transpose()?}),
            )
        }
        Request::History { key } => {
            validate_key(&key)?;
            let rows = store
                .history(key.as_bytes())
                .map_err(wrap)?
                .into_iter()
                .map(entry)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(json!({"key":key,"watermark":store.watermark().map_err(wrap)?,"entries":rows}))
        }
        Request::Scenario | Request::Kernel => {
            unreachable!("handled before opening persistent data")
        }
    }
}

fn main() {
    let result = (|| {
        let mut bytes = Vec::new();
        io::stdin()
            .lock()
            .take(REQUEST_CAP + 1)
            .read_until(b'\n', &mut bytes)
            .map_err(wrap)?;
        if bytes.len() as u64 > REQUEST_CAP {
            return Err("Request exceeds 32 KiB.".into());
        }
        let request = serde_json::from_slice::<Request>(&bytes)
            .map_err(|_| "Invalid research command.".to_owned())?;
        execute(request)
    })();
    let response = match result {
        Ok(result) => json!({"ok":true,"result":result}),
        Err(error) => json!({"ok":false,"error":error}),
    };
    println!("{}", response);
}
