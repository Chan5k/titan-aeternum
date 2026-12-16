//! Public-Engine differential qualification of legacy vs incremental SQL.
//! Raw images are compared before decoding anything for evidence. Run:
//! cargo test --release --locked --test core_incremental_snapshot_equivalence -- --nocapture --test-threads=1
//! Lines following B1: are JSON witnesses. TITAN_B1_FAILURE_DIR optionally selects
//! a parent directory for retained, first-divergence snapshots.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use tempfile::{tempdir, TempDir};
use titan::{storage::Store, tx::Engine};

type Reply = Result<Value, String>;

fn sql(text: &str) -> Value {
    json!({"type":"sql","sql":text,"params":[]})
}

fn guard(text: &str, deadline: u64) -> Value {
    let mut op = sql(text);
    op["guarded_request"] = json!(true);
    op["request_id"] = json!(format!("r1.{deadline}.{deadline:032x}"));
    op
}

fn session(text: &str) -> Value {
    let mut op = sql(text);
    op["tx"] = json!("writer");
    op
}

fn without_clock(mut result: Reply) -> Reply {
    if let Ok(value) = &mut result {
        if let Some(plan) = value.get_mut("plan").and_then(Value::as_array_mut) {
            for op in plan {
                op.as_object_mut().unwrap().remove("elapsed_us");
            }
        }
    }
    result
}

fn sha(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

fn meta(bytes: &[u8]) -> Value {
    let n = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    serde_json::from_slice(&bytes[16..16 + n]).unwrap()
}

struct Pair {
    legacy: Engine,
    v3: Engine,
    dir: TempDir,
    history: &'static str,
    index: u64,
}

impl Pair {
    fn new(history: &'static str) -> Self {
        let dir = tempdir().unwrap();
        Self {
            legacy: Engine::open(dir.path().join("legacy")).unwrap(),
            v3: Engine::open(dir.path().join("v3")).unwrap(),
            dir,
            history,
            index: 0,
        }
    }

    fn fail(
        &self,
        label: &str,
        why: &str,
        left: &[u8],
        right: &[u8],
        expected: Option<&[u8]>,
    ) -> ! {
        let dir = match std::env::var_os("TITAN_B1_FAILURE_DIR") {
            Some(path) => {
                fs::create_dir_all(&path).unwrap();
                tempfile::tempdir_in(path).unwrap()
            }
            None => tempdir().unwrap(),
        }
        .keep();
        let info = format!(
            "{} first divergent index {} ({label}): {why}",
            self.history, self.index
        );
        fs::write(dir.join("index.txt"), &info).unwrap();
        fs::write(dir.join("legacy.snap"), left).unwrap();
        fs::write(dir.join("v3.snap"), right).unwrap();
        if let Some(bytes) = expected {
            fs::write(dir.join("expected.snap"), bytes).unwrap();
        }
        panic!("{info}; snapshots retained at {}", dir.display());
    }

    fn compare(
        &self,
        event: &str,
        label: &str,
        replies: Option<(&Reply, &Reply)>,
        expected: Option<&[u8]>,
    ) -> Value {
        let left = self.legacy.export_snapshot();
        let right = self.v3.export_snapshot();
        if left.is_err() || right.is_err() {
            let why = format!(
                "snapshot export: {:?} / {:?}",
                left.as_ref().err(),
                right.as_ref().err()
            );
            self.fail(
                label,
                &why,
                &left.unwrap_or_default(),
                &right.unwrap_or_default(),
                expected,
            );
        }
        let (left, right) = (left.unwrap(), right.unwrap());
        if left != right || expected.is_some_and(|s| left != s) {
            self.fail(label, "canonical bytes differ", &left, &right, expected);
        }
        let mut outcome = None;
        let mut result_sha = None;
        if let Some((a, b)) = replies {
            // Compare encodings: Value equality alone loses the sign of -0.0.
            let (a_bytes, b_bytes) = (
                serde_json::to_vec(a).unwrap(),
                serde_json::to_vec(b).unwrap(),
            );
            if a_bytes != b_bytes {
                self.fail(
                    label,
                    &format!(
                        "immediate reply mismatch: {} / {}",
                        sha(&a_bytes),
                        sha(&b_bytes)
                    ),
                    &left,
                    &right,
                    expected,
                );
            }
            outcome = Some(if a.is_ok() { "ok" } else { "error" });
            result_sha = Some(sha(&a_bytes));
        }
        let m = meta(&left);
        assert_eq!(m["applied"], self.index, "{label}");
        assert_eq!(self.legacy.applied_index(), self.index, "{label}");
        assert_eq!(self.v3.applied_index(), self.index, "{label}");
        let stats = self.v3.stats();
        let overlay = &stats["incremental_overlay"];
        let profile = &stats["last_local_apply"];
        let count = |key: &str| overlay[key].as_u64().unwrap_or_default();
        let receipts = m["receipts"].as_array().unwrap();
        let record = json!({
            "history":self.history,"index":self.index,"event":event,"label":label,
            "equal":true,"bytes":left.len(),"sha256":sha(&left),
            "snapshot_version":std::str::from_utf8(&left[..8]).unwrap(),
            "outcome":outcome,"result_sha256":result_sha,
            "head":m["head"],"version":m["version"],"writes":m["writes"],"committed":m["committed"],
            "deduplicated":m["deduplicated"],"receipts":receipts.len(),
            "active":m["active"].as_object().unwrap().len(),
            "anchor":overlay["anchor"],"records":count("rows")+count("indexes"),
            "payload_bytes":count("payload_bytes"),
            "incremental":event=="apply" && profile["incremental"]==true,
            "reanchored":event=="apply" && profile["incremental_reanchored"]==true
        });
        println!("B1:{record}");
        record
    }

    fn step(&mut self, label: &str, op: Value) -> (Reply, Value) {
        self.index += 1;
        let a = self.legacy.apply(self.index, &op);
        let b = self.v3.apply(self.index, &op);
        if a.is_err() || b.is_err() {
            self.fail(
                label,
                &format!("storage error: {:?} / {:?}", a.err(), b.err()),
                &self.legacy.export_snapshot().unwrap_or_default(),
                &self.v3.export_snapshot().unwrap_or_default(),
                None,
            );
        }
        let a = without_clock(a.unwrap());
        let b = without_clock(b.unwrap());
        let record = self.compare("apply", label, Some((&a, &b)), None);
        (a, record)
    }

    fn ok(&mut self, label: &str, op: Value) -> (Value, Value) {
        let (result, record) = self.step(label, op);
        (
            result.unwrap_or_else(|e| panic!("index {} {label}: {e}", self.index)),
            record,
        )
    }

    fn mutate(&mut self, label: &str, op: Value, affected: u64, point: bool) -> Value {
        let (result, record) = self.ok(label, op);
        assert_eq!(result["affected"], affected, "{label}");
        assert_eq!(record["incremental"], point, "{label}");
        record
    }

    fn reopen(mut self, label: &str) -> Self {
        let before = self.legacy.export_snapshot().unwrap();
        for db in [&mut self.legacy, &mut self.v3] {
            assert!(db
                .export_snapshot_with_limit(before.len() - 1)
                .unwrap()
                .is_none());
            assert!(
                db.export_snapshot_with_limit(before.len())
                    .unwrap()
                    .as_deref()
                    == Some(&before)
            );
            db.checkpoint().unwrap();
        }
        let overlay = &self.v3.stats()["incremental_overlay"];
        drop(self.legacy);
        drop(self.v3);
        // Inspect persisted keys and count actual value bytes independently
        // of the Engine profile. A pinned transaction can be V2 on both sides.
        let legacy_key: &[u8] = if before.starts_with(b"TITNSM01") {
            b"tx/state/1"
        } else {
            b"tx/state/2"
        };
        for name in ["legacy", "v3"] {
            let store = Store::open(self.dir.path().join(name)).unwrap();
            let is_v3 = name == "v3" && !overlay.is_null();
            let key = if is_v3 { b"tx/state/3" } else { legacy_key };
            let state = store.prefix(b"tx/state/").unwrap();
            assert_eq!(state.len(), 1, "{label}: {name} state inventory");
            assert_eq!(state[0].0, key, "{label}: {name} physical format");
            let entries = store.prefix(b"tx/overlay/").unwrap();
            if is_v3 {
                let rows = entries
                    .iter()
                    .filter(|(k, _)| k.starts_with(b"tx/overlay/3/r/"))
                    .count();
                let indexes = entries
                    .iter()
                    .filter(|(k, _)| k.starts_with(b"tx/overlay/3/i/"))
                    .count();
                let bytes: usize = entries.iter().map(|(_, v)| v.len()).sum();
                assert_eq!(rows + indexes, entries.len(), "{label}");
                assert_eq!(overlay["rows"], rows, "{label}");
                assert_eq!(overlay["indexes"], indexes, "{label}");
                assert_eq!(overlay["payload_bytes"], bytes, "{label}");
            } else {
                assert!(entries.is_empty(), "{label}: unexpected {name} overlay");
            }
        }
        self.legacy = Engine::open(self.dir.path().join("legacy")).unwrap();
        self.v3 = Engine::open(self.dir.path().join("v3")).unwrap();
        assert_eq!(self.legacy.stats()["incremental_sql"], false);
        if self.v3.stats()["incremental_overlay"].is_null() {
            // BEGIN can force a return to the legacy physical format.
            self.v3.enable_incremental();
        }
        assert_eq!(self.v3.stats()["incremental_sql"], true);
        self.compare("reopen", label, None, Some(&before));
        self
    }

    fn seed(history: &'static str) -> Self {
        let mut p = Self::new(history);
        p.ok(
            "seed_schema",
            sql("CREATE TABLE a (id INT PRIMARY KEY, code TEXT UNIQUE, n INT, x REAL)"),
        );
        p.mutate(
            "seed_rows",
            sql("INSERT INTO a VALUES (1,'one',10,0),(2,'two',20,0)"),
            2,
            false,
        );
        let text = "UPDATE a SET n=n+1 WHERE id=2";
        let mut seed = guard(text, p.index + 1);
        if history == "v1" {
            seed.as_object_mut().unwrap().remove("guarded_request");
        }
        p.mutate("seed_receipt", seed, 1, false);
        let before = p.legacy.export_snapshot().unwrap();
        assert_eq!(
            &before[..8],
            if history == "v1" {
                b"TITNSM01"
            } else {
                b"TITNSM02"
            }
        );
        p.v3.migrate_incremental().unwrap();
        let migrated = p.compare("migrate", "seed", None, Some(&before));
        assert_eq!(migrated["anchor"], p.index);
        p.reopen("migration")
    }

    // Install newer images, not merely same-index no-ops. Both recipients
    // initially hold the previous image; one already uses V3. Fork a valid
    // alternate command at the same slot to test rejection *after* checksum.
    fn transfer(mut self, label: &str) -> Self {
        let old_index = self.index;
        let prior = self.legacy.export_snapshot().unwrap();
        let mut dest = Self::new(self.history);
        dest.legacy.install_snapshot(old_index, &prior).unwrap();
        dest.v3.install_snapshot(old_index, &prior).unwrap();
        dest.v3.migrate_incremental().unwrap();
        let conflict_dir = tempdir().unwrap();
        let mut fork = Engine::open(conflict_dir.path()).unwrap();
        fork.install_snapshot(old_index, &prior).unwrap();
        self.mutate(
            "cross_source",
            sql("UPDATE a SET n=n+1 WHERE id=1"),
            1,
            true,
        );
        fork.apply(self.index, &sql("UPDATE a SET n=n+99 WHERE id=1"))
            .unwrap()
            .unwrap();
        let conflict = fork.export_snapshot().unwrap();
        let legacy = self.legacy.export_snapshot().unwrap();
        let incremental = self.v3.export_snapshot().unwrap();
        assert!(conflict != legacy);
        dest.index = self.index;
        dest.legacy
            .install_snapshot(dest.index, &incremental)
            .unwrap();
        dest.v3.install_snapshot(dest.index, &legacy).unwrap();
        let installed = dest.compare("cross_install", label, None, Some(&legacy));
        assert_eq!(installed["anchor"], dest.index);
        assert_eq!(installed["records"], 0);
        dest.legacy
            .install_snapshot(dest.index, &incremental)
            .unwrap();
        dest.v3.install_snapshot(dest.index, &legacy).unwrap();
        dest.compare("equal_install", label, None, Some(&legacy));
        for db in [&mut dest.legacy, &mut dest.v3] {
            let err = db.install_snapshot(dest.index, &conflict).unwrap_err();
            assert!(
                err.to_string()
                    .contains("conflicting snapshot at applied index"),
                "{err}"
            );
        }
        dest.compare("conflict_rejected", label, None, Some(&legacy));
        let mut dest = dest.reopen(label);
        dest.mutate(
            "cross_continue",
            sql("UPDATE a SET n=n+5 WHERE id=2"),
            1,
            true,
        );
        dest
    }
}

fn mixed_history(mut p: Pair) -> Pair {
    for value in [-0.0f64, 0.0, -0.0, 0.0] {
        let mut op = sql("UPDATE a SET x=$1 WHERE id=1");
        op["params"] = json!([value]);
        let r = p.mutate(
            if value.is_sign_negative() {
                "negative_zero"
            } else {
                "positive_zero"
            },
            op,
            1,
            true,
        );
        assert_eq!(r["records"], u64::from(value.is_sign_negative()));
        let rows = p.ok("zero_read", sql("SELECT x FROM a WHERE id=1")).0;
        assert_eq!(
            rows["rows"][0][0].as_f64().unwrap().to_bits(),
            value.to_bits()
        );
    }
    for text in [
        "UPDATE a SET code=NULL WHERE id=1",
        "UPDATE a SET code='one' WHERE id=2",
        "UPDATE a SET code='two' WHERE id=1",
    ] {
        p.mutate("unique_handoff", sql(text), 1, true);
    }
    p = p.reopen("handoff");
    assert_eq!(
        p.ok("handoff_owner", sql("SELECT id FROM a WHERE code='one'"))
            .0["rows"],
        json!([[2]])
    );
    p.mutate("delete_anchor", sql("DELETE FROM a WHERE id=1"), 1, true);
    p = p.reopen("tombstone");
    assert_eq!(
        p.ok("deleted_absent", sql("SELECT id FROM a WHERE id=1")).0["rows"],
        json!([])
    );
    let before = p.mutate(
        "reinsert_anchor",
        sql("INSERT INTO a VALUES(1,'two',10,0)"),
        1,
        true,
    );
    let noop = p.mutate("zero_rows", sql("UPDATE a SET n=42 WHERE id=404"), 0, true);
    for counter in ["committed", "writes"] {
        assert_eq!(noop[counter], before[counter].as_u64().unwrap() + 1);
    }
    assert_eq!(noop["version"], p.index);
    assert_eq!(noop["records"], before["records"]);
    p = p.transfer("pre_guard");
    let failed = guard("INSERT INTO a VALUES(3,'one',30,0)", p.index + 1);
    let error = p.step("guarded_failure", failed.clone()).0.unwrap_err();
    assert!(error.contains("unique violation"), "{error}");
    p.mutate(
        "repair_unique",
        sql("UPDATE a SET code='three' WHERE id=2"),
        1,
        true,
    );
    p = p.reopen("guarded_repair");
    let (retry, r) = p.step("guarded_retry", failed.clone());
    assert_eq!(retry.unwrap_err(), error);
    assert_eq!(r["deduplicated"], 1);
    p.mutate(
        "repair_proof",
        sql(failed["sql"].as_str().unwrap()),
        1,
        true,
    );

    // Untagged entries advance log time without consuming FIFO capacity.
    // Retry an expired but still cached receipt exactly at the FIFO edge.
    let mut last = Value::Null;
    for i in 0..127 {
        let text = "UPDATE a SET n=n+1 WHERE id=1";
        if i % 4 == 0 {
            p.mutate("fifo_untagged", sql(text), 1, true);
        }
        if i % 2 == 0 {
            last = guard(text, p.index + 1);
            p.mutate("fifo_guarded", last.clone(), 1, true);
        } else {
            let mut legacy = sql(text);
            legacy["request_id"] = json!(format!("legacy-{i}"));
            p.mutate("fifo_legacy", legacy, 1, true);
        }
    }
    let (retained, edge) = p.step("fifo_retained", failed.clone());
    assert_eq!(retained.unwrap_err(), error);
    assert_eq!(edge["receipts"], 128);
    assert_eq!(edge["deduplicated"], 2);
    p.mutate(
        "fifo_evict",
        guard("UPDATE a SET n=n+1 WHERE id=2", p.index + 1),
        1,
        true,
    );
    p = p.transfer("guarded_full_fifo");
    let (expired, r) = p.step("fifo_expired", failed);
    assert!(expired.unwrap_err().starts_with("REQUEST_EXPIRED"));
    assert_eq!(r["deduplicated"], 2);
    let replay = p.mutate("fifo_replay", last, 1, false);
    assert_eq!(replay["deduplicated"], 3);
    assert_eq!(replay["version"], r["version"]);

    assert_eq!(p.ok("tx_begin", session("BEGIN")).1["reanchored"], true);
    p.mutate(
        "tx_write",
        session("UPDATE a SET n=222 WHERE id=2"),
        1,
        false,
    );
    let image = p.index;
    p.ok("tx_savepoint", session("SAVEPOINT partial"));
    p.mutate(
        "tx_discard",
        session("UPDATE a SET n=333 WHERE id=2"),
        1,
        false,
    );
    p = p.reopen("pinned_savepoint");
    p.ok("tx_rollback_to", session("ROLLBACK TO partial"));
    assert_eq!(
        p.ok("tx_view", session("SELECT n FROM a WHERE id=2")).0["rows"],
        json!([[222]])
    );
    let commit = p.ok("tx_commit", session("COMMIT")).1;
    assert_eq!(commit["head"], image);
    assert_eq!(commit["version"], p.index);
    assert_ne!(commit["head"], commit["version"]);
    p = p.reopen("committed_image");
    let next = p.mutate(
        "point_after_commit",
        sql("UPDATE a SET n=n+1 WHERE id=2"),
        1,
        true,
    );
    assert_eq!(next["anchor"], image);
    p.ok("abort_begin", session("BEGIN"));
    p.mutate("abort_write", session("DELETE FROM a WHERE id=2"), 1, false);
    p.ok("abort_rollback", session("ROLLBACK"));
    assert_eq!(
        p.ok("abort_preserved", sql("SELECT n FROM a WHERE id=2")).0["rows"],
        json!([[223]])
    );
    p.mutate(
        "point_before_multi",
        sql("UPDATE a SET n=n+1 WHERE id=1"),
        1,
        true,
    );
    let multi = p.mutate("multi_row", sql("UPDATE a SET n=n+10 WHERE id>0"), 3, false);
    assert_eq!(multi["reanchored"], true);
    for (label, text) in [
        ("non_pk_predicate", "UPDATE a SET n=n+1 WHERE code='one'"),
        ("pk_move", "UPDATE a SET id=4 WHERE id=3"),
    ] {
        p.mutate(
            "before_fallback",
            sql("UPDATE a SET n=n+1 WHERE id=1"),
            1,
            true,
        );
        assert_eq!(p.mutate(label, sql(text), 1, false)["reanchored"], true);
    }
    p.mutate(
        "before_alter",
        sql("UPDATE a SET n=n+1 WHERE id=1"),
        1,
        true,
    );
    assert_eq!(
        p.ok(
            "alter",
            sql("ALTER TABLE a ADD COLUMN country TEXT NOT NULL DEFAULT 'RO'")
        )
        .1["reanchored"],
        true
    );
    p.mutate(
        "alter_point",
        sql("UPDATE a SET country='NL' WHERE id=1"),
        1,
        true,
    );
    assert_eq!(p.ok("drop", sql("DROP TABLE a")).1["reanchored"], true);
    p.ok(
        "recreate",
        sql("CREATE TABLE a (id INT PRIMARY KEY, n INT)"),
    );
    p.mutate("fresh_parent", sql("INSERT INTO a VALUES (1,9)"), 1, true);
    assert_eq!(
        p.ok(
            "fk_schema",
            sql("CREATE TABLE child (id INT PRIMARY KEY, parent INT REFERENCES a(id))")
        )
        .1["reanchored"],
        true
    );
    p.mutate(
        "fk_outbound",
        sql("INSERT INTO child VALUES (1,1)"),
        1,
        false,
    );
    p.mutate("fk_inbound", sql("UPDATE a SET n=44 WHERE id=1"), 1, false);
    assert!(p
        .step("fk_rejected", sql("INSERT INTO child VALUES (2,99)"))
        .0
        .unwrap_err()
        .contains("foreign key"));
    p.reopen("schema")
}

fn caps(mut p: Pair) {
    // Exercise both physical rollovers at their production thresholds, with
    // the other cap still below threshold. Never reduce either cap in tests.
    let cols = (1..128)
        .map(|i| format!("v{i} INT UNIQUE"))
        .collect::<Vec<_>>()
        .join(",");
    p.ok(
        "record_schema",
        sql(&format!("CREATE TABLE wide (id INT PRIMARY KEY,{cols})")),
    );
    for i in 1..=128u64 {
        let list = vec![i.to_string(); 128].join(",");
        let r = p.mutate(
            "record_fill",
            sql(&format!("INSERT INTO wide VALUES ({list})")),
            1,
            true,
        );
        assert_eq!(r["records"], 128 * i);
        assert!(r["payload_bytes"].as_u64().unwrap() < 32 << 20);
    }
    p = p.reopen("record_threshold");
    let r = p.mutate(
        "record_rollover",
        sql("UPDATE wide SET v1=211 WHERE id=12"),
        1,
        false,
    );
    assert_rollover(&r, p.index);
    p = p.reopen("record_reanchored");
    p.ok("retire_wide", sql("DROP TABLE wide"));
    p.ok(
        "payload_schema",
        sql("CREATE TABLE payload (id INT PRIMARY KEY, tag TEXT UNIQUE)"),
    );
    // The full tag is stored both in the row and its UNIQUE ownership record.
    let prefix = "Q".repeat(127 * 1024);
    let mut total = 0;
    for i in 1..=140u64 {
        let mut op = sql("INSERT INTO payload VALUES ($1,$2)");
        op["params"] = json!([i, format!("{prefix}-{i}")]);
        let r = p.mutate("payload_fill", op, 1, true);
        assert_eq!(r["records"], 2 * i);
        let bytes = r["payload_bytes"].as_u64().unwrap();
        assert!(bytes > total);
        total = bytes;
        if total >= 32 << 20 {
            break;
        }
    }
    assert!(total >= 32 << 20);
    p = p.reopen("payload_threshold");
    let r = p.mutate(
        "payload_rollover",
        sql("INSERT INTO payload VALUES (1000,'end')"),
        1,
        false,
    );
    assert_rollover(&r, p.index);
    p = p.reopen("payload_reanchored");
    p.mutate(
        "payload_resume",
        sql("UPDATE payload SET tag='again' WHERE id=1000"),
        1,
        true,
    );
    assert_eq!(
        p.ok(
            "payload_verify",
            sql("SELECT id FROM payload WHERE tag='again'")
        )
        .0["rows"],
        json!([[1000]])
    );
}

fn assert_rollover(r: &Value, index: u64) {
    assert_eq!(r["reanchored"], true);
    assert_eq!(r["anchor"], index);
    assert_eq!(r["records"], 0);
    assert_eq!(r["payload_bytes"], 0);
}

#[test]
fn legacy_v1_to_v3() {
    caps(mixed_history(Pair::seed("v1")));
}

#[test]
fn guarded_v2_to_v3() {
    caps(mixed_history(Pair::seed("v2")));
}
