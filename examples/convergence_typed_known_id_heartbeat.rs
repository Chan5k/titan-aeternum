//! Fixed synthetic known-ID heartbeat against a disposable in-process Engine.
//! No CLI data path, worker/session/network transport, guarded ID, nor retries.
use serde::Deserialize;
use serde_json::{json, Value as V};
use sha2::{Digest, Sha256};
use titan::tx::Engine;

const TAG: &str = "00000000-0000-4000-8000-000000000022";
const TTL: i64 = 30_000_000;
const CASES: &str = include_str!("../tests/convergence/heartbeat_cases.json");
const SCHEMA: &str = "CREATE TABLE convergence_lease_jobs (id BIGINT PRIMARY KEY,state TEXT NOT NULL,owner TEXT NOT NULL,epoch BIGINT NOT NULL,fence TEXT NOT NULL,heartbeat_us BIGINT NOT NULL,fixture_tag UUID NOT NULL)";
const INSERT: &str = "INSERT INTO convergence_lease_jobs VALUES ($1,$2,$3,$4,$5,$6,$7)";
const INLINE_FORM: &str = "UPDATE convergence_lease_jobs SET heartbeat_us=$1 WHERE id=$2 AND state='running' AND owner=$3 AND epoch=$4 AND fence=$5 AND heartbeat_us <= $1 AND heartbeat_us >= $1 - 30000000";
const HEARTBEAT: &str = "UPDATE convergence_lease_jobs SET heartbeat_us=$1 WHERE id=$2 AND state='running' AND owner=$3 AND epoch=$4 AND fence=$5 AND heartbeat_us <= $1 AND heartbeat_us >= $6";
const READ: &str = "SELECT id,state,owner,epoch,fence,heartbeat_us,fixture_tag FROM convergence_lease_jobs WHERE id=$1";
const READ_ALL: &str = "SELECT id,state,owner,epoch,fence,heartbeat_us,fixture_tag FROM convergence_lease_jobs ORDER BY id";

#[derive(Deserialize)]
struct Corpus {
    schema_version: u32,
    rows: Vec<Seed>,
    attempts: Vec<Attempt>,
}
#[derive(Deserialize)]
struct Seed {
    id: i64,
    state: String,
    owner: String,
    epoch: i64,
    fence: String,
    heartbeat_us: String,
}
#[derive(Deserialize)]
struct Attempt {
    label: String,
    id: i64,
    owner: String,
    epoch: i64,
    fence: String,
    as_of_us: String,
    expected: String,
}

fn sha(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

fn command(sql: &str, params: V) -> V {
    json!({"type":"sql","sql":sql,"params":params})
}

fn execute(e: &mut Engine, sql: &str, params: V) -> Result<V, String> {
    let n = e.applied_index() + 1;
    e.apply(n, &command(sql, params)).expect("offline native state-machine apply")
}

fn read(e: &Engine, sql: &str, params: V) -> V {
    e.read_committed(&command(sql, params)).expect("read offline committed image")["rows"].clone()
}

fn main() {
    assert_eq!(std::env::args_os().count(), 1, "proof accepts no path or data");
    let fixed: Corpus = serde_json::from_str(CASES).unwrap();
    assert_eq!(fixed.schema_version, 1);
    let fs = tempfile::tempdir().expect("private disposable local state");
    let path = fs.path().join("engine");
    let mut e = Engine::open(&path).unwrap();
    execute(&mut e, SCHEMA, json!([])).unwrap();

    for seed in fixed.rows {
        let unix: i64 = seed.heartbeat_us.parse().unwrap();
        let reply = execute(&mut e, INSERT, json!([seed.id, seed.state, seed.owner, seed.epoch, seed.fence, unix, TAG])).unwrap();
        assert_eq!(reply["affected"], 1);
    }
    let initial_rows = read(&e, READ_ALL, json!([]));
    let report = e.stats();
    assert_eq!(report["incremental_sql"], false);
    let types: Vec<V> = report["catalog"][0]["columns"].as_array().unwrap().iter().map(|c| {
        json!([c["name"], c["kind"], c["nullable"], c["primary"]])
    }).collect();
    assert_eq!(types, vec![
        json!(["id","Integer",false,true]),json!(["state","Text",false,false]),
        json!(["owner","Text",false,false]),json!(["epoch","Integer",false,false]),
        json!(["fence","Text",false,false]),json!(["heartbeat_us","Integer",false,false]),json!(["fixture_tag","Uuid",false,false]),
    ]);
    let first = &fixed.attempts[0];
    let inline_args = json!([first.as_of_us.parse::<i64>().unwrap(), first.id, first.owner, first.epoch, first.fence]);
    let index = e.applied_index() + 1;
    let diagnosed = execute(&mut e, INLINE_FORM, inline_args)
        .expect_err("the typed binder must reject legacy inline BIGINT subtraction");
    assert!(diagnosed.contains("exact decimal arithmetic requires exact operands"), "{diagnosed}");
    assert_eq!(e.applied_index(), index);
    assert_eq!(read(&e, READ_ALL, json!([])), initial_rows);
    let incompatible_inline = json!({
        "sql":INLINE_FORM,"diagnostic":diagnosed,"unchanged_rows":true,"logical_index":index,
    });
    let mut cases = Vec::new();
    for a in fixed.attempts {
        let as_of: i64 = a.as_of_us.parse().unwrap();
        let before = read(&e, READ, json!([a.id]));
        let all_before = read(&e, READ_ALL, json!([]));
        let index = e.applied_index();
        let cutoff = as_of.checked_sub(TTL);
        let dispatched = cutoff.is_some();
        let (status, affected, diagnostic) = if let Some(lower) = cutoff {
            match execute(&mut e, HEARTBEAT, json!([as_of, a.id, a.owner, a.epoch, a.fence, lower])) {
                Ok(value) if value["affected"] == 1 => ("applied", json!(1), V::Null),
                Ok(value) if value["affected"] == 0 => ("stale", json!(0), V::Null),
                other => panic!("{}: unexpected native result {other:?}", a.label),
            }
        } else {
            ("arithmetic_refused",V::Null,json!("checked signed int64 cutoff underflow"))
        };
        assert_eq!(e.applied_index(), index + u64::from(dispatched));
        assert_eq!(status, a.expected, "{}", a.label);
        let after = read(&e, READ, json!([a.id]));
        let all_after = read(&e, READ_ALL, json!([]));
        if status == "applied" {
            let mut expected = all_before.clone();
            let target = expected.as_array_mut().unwrap().iter_mut()
                .find(|row| row[0] == a.id).expect("known ID");
            target[5] = json!(as_of);
            assert_eq!(all_after, expected, "only the proposed row's heartbeat may change");
        } else {
            assert_eq!(before, after);
            assert_eq!(all_before, all_after, "refusal mutated a row");
        }
        cases.push(json!({"label":a.label,"after":after,"affected":affected,"before":before,
            "status":status,"as_of_us":as_of,"cutoff_us":cutoff,"mutation_dispatched":dispatched,"diagnostic":diagnostic,"local_apply_index_before":index,"local_apply_index_after":e.applied_index()}));
    }
    let final_rows = read(&e, READ_ALL, json!([]));
    let snapshot = e.export_snapshot().unwrap();
    let snapshot_sha256 = sha(&snapshot);
    let final_applied = e.applied_index();
    drop(e);
    let reopened = Engine::open(&path).unwrap();
    assert_eq!(reopened.applied_index(), final_applied);
    assert_eq!(reopened.export_snapshot().unwrap(), snapshot);
    assert_eq!(read(&reopened, READ_ALL, json!([])), final_rows);
    println!("{}",json!({
        "engine":"titan-offline-typed-full-image","schema":types,"fixed_sql":HEARTBEAT,"fixture_tag":TAG,"incompatible_inline":incompatible_inline,
        "corpus_sha256":sha(CASES.as_bytes()),"initial_rows":initial_rows,"final_rows":final_rows,
        "cases":cases,"final_local_apply_index":final_applied,"snapshot_sha256":snapshot_sha256,
        "native_store_closed_reopened":true,"network_or_guarded_replay_tested":false,
    }));
}
