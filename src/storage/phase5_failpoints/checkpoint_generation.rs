//! Native fixed-sequence checkpoint oracles. SIGKILL tests do not simulate
//! loss of kernel caches or machine power.
use super::*;
use crate::storage::{
    generation_manifest::{checkpoint_path, wal_path, Manifest, MAX_SEALED},
    pages::Snapshot,
    BatchOp, CheckpointBudget, Entry, Record, Store,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);
thread_local! {
    pub(super) static GATE: RefCell<Option<Gate>> = const { RefCell::new(None) };
}

// The native builder stops after its first record, before it reads the rest.
// Only the test's own worker has this gate armed.
pub(crate) fn builder_gate() {
    GATE.with(|gate| {
        if let Some((hit, go)) = gate.borrow_mut().take() {
            hit.send(()).expect("checkpoint test stopped");
            go.recv_timeout(Duration::from_secs(15))
                .expect("foreground writes did not complete during the paused build");
        }
    });
}

const TEST: &str =
    "storage::phase5_failpoints::checkpoint_generation::interrupted_generations_preserve_suffix";
const BEFORE_ROTATION: &str = "generation.rotate_before_selector";
const AFTER_ROTATION: &str = "generation.rotate_after_selector";
const BEFORE_PUBLISH: &str = "generation.before_selector";
const AFTER_PUBLISH: &str = "generation.after_selector";
const BEFORE_RECLAIM: &str = "generation.before_reclaim";
const AFTER_RECLAIM: &str = "generation.after_reclaim";
const ACK1: &str = "generation.suffix_ack_1";
const ACK2: &str = "generation.suffix_ack_2";
const ACK3: &str = "generation.suffix_ack_3";

fn put(key: &[u8], value: &[u8]) -> BatchOp {
    (key.to_vec(), Some(value.to_vec()))
}

fn delete(key: &[u8]) -> BatchOp {
    (key.to_vec(), None)
}

fn apply_model(model: &mut Model, batch: &[BatchOp]) {
    for (key, value) in batch {
        match value {
            Some(value) => {
                model.insert(key.clone(), value.clone());
            }
            None => {
                model.remove(key);
            }
        }
    }
}

fn base() -> Vec<BatchOp> {
    vec![
        put(b"", b"empty-key"),
        put(b"cut-delete", b"will-be-deleted"),
        put(b"existing", b"old"),
        put(b"\x00binary", &vec![0x11; 11_531]),
        put(b"untouched", b"same-value-at-different-page-location"),
        put(b"z-delete", b"not-in-live-suffix"),
    ]
}

fn cut() -> Vec<BatchOp> {
    vec![
        put(b"existing", b"at-cut"),
        delete(b"cut-delete"),
        put(b"cut-insert", b"at-cut"),
        put(b"\xfeempty-value", b""),
    ]
}

fn suffix1() -> Vec<BatchOp> {
    vec![
        put(b"existing", &vec![0x22; 13_841]),
        delete(b"z-delete"),
        put(b"suffix-insert", b"first-suffix-only-value"),
        put(b"cut-delete", b"reinserted-after-cut"),
    ]
}

fn suffix2() -> Vec<BatchOp> {
    vec![
        put(b"existing", b"second-suffix-value"),
        delete(b"cut-insert"),
        put(b"\x00binary", &vec![0xa7; 10_405]),
        delete(b"suffix-insert"),
    ]
}

fn suffix3() -> Vec<BatchOp> {
    vec![
        put(b"suffix-insert", b"reinserted-after-publication"),
        put(b"existing", b"after-publication"),
    ]
}

fn seed(dir: &Path) -> io::Result<Store> {
    let mut store = Store::open_with_cache(dir, 2)?;
    store.apply(&base())?;
    store.checkpoint()?;
    store.enable_checkpoint_generations()?;
    store.apply(&cut())?;
    assert_eq!(store.stats().checkpoint_sequence, 1);
    assert_eq!(store.stats().sequence, 2);
    Ok(store)
}

fn expected(suffix_count: usize) -> Model {
    let mut model = Model::new();
    apply_model(&mut model, &base());
    apply_model(&mut model, &cut());
    for batch in [suffix1(), suffix2(), suffix3()].iter().take(suffix_count) {
        apply_model(&mut model, batch);
    }
    model
}

fn assert_state(store: &Store, model: &Model, selected: u64, latest: u64) -> io::Result<()> {
    let stats = store.stats();
    assert_eq!(stats.checkpoint_sequence, selected);
    assert_eq!(stats.sequence, latest);
    assert_eq!(stats.keys, model.len());
    assert_eq!(
        store.prefix(b"")?,
        model.clone().into_iter().collect::<Vec<Record>>()
    );
    for key in [
        b"cut-delete".as_slice(),
        b"cut-insert",
        b"existing",
        b"untouched",
        b"z-delete",
        b"suffix-insert",
        b"\x00binary",
        b"\xfeempty-value",
    ] {
        assert_eq!(store.try_get(key)?.as_ref(), model.get(key), "{key:?}");
    }
    Ok(())
}

fn read_manifest(dir: &Path) -> io::Result<Manifest> {
    Manifest::read(dir)?.ok_or_else(|| io::Error::other("expected selected generation"))
}

fn digest_ordered(records: &[Record]) -> io::Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(records)?)
    ))
}

fn inspect_selected(dir: &Path, sequence: u64, expected: &Model) -> io::Result<String> {
    // Replaying the suffix here could hide a moving checkpoint. Read only the
    // immutable pages explicitly named by the persisted selector.
    let m = read_manifest(dir)?;
    let c = m.checkpoint.as_ref().expect("selected checkpoint");
    assert_eq!(c.sequence, sequence);
    let (snap, index) = Snapshot::open(&checkpoint_path(dir, c.id), 2)?;
    assert_eq!(snap.seq, sequence);
    let mut model = Model::new();
    index.visit::<io::Error>(b"", None, |key, entry| {
        let Entry::Clean(location) = entry else {
            panic!("non-page-backed checkpoint entry");
        };
        assert!(model
            .insert(key.to_vec(), snap.read(key, *location)?)
            .is_none());
        Ok(())
    })?;
    assert_eq!(&model, expected);
    digest_ordered(&model.into_iter().collect::<Vec<_>>())
}

fn artifacts(dir: &Path) -> io::Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.starts_with("wal-") || name.starts_with("checkpoint-") || name.ends_with(".next") {
            found.insert(name);
        }
    }
    Ok(found)
}

fn assert_reclaimed(dir: &Path) -> io::Result<()> {
    let m = read_manifest(dir)?;
    assert!(
        m.sealed.is_empty(),
        "selected manifest retains covered segments"
    );
    let file_name =
        |path: std::path::PathBuf| path.file_name().unwrap().to_string_lossy().into_owned();
    let expected = BTreeSet::from([
        file_name(checkpoint_path(dir, m.checkpoint.unwrap().id)),
        file_name(wal_path(dir, m.active.id)),
    ]);
    assert_eq!(
        artifacts(dir)?,
        expected,
        "unreferenced generation files leaked"
    );
    Ok(())
}

#[test]
fn fixed_image_and_acknowledged_writes_during_build_and_before_publication() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let mut store = seed(path)?;
    let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
    let (hit, at_gate) = mpsc::channel();
    let (go, continue_build) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        GATE.with(|gate| *gate.borrow_mut() = Some((hit, continue_build)));
        capture.build()
    });
    at_gate
        .recv_timeout(Duration::from_secs(15))
        .expect("builder did not hit the mid-build barrier");
    store.apply(&suffix1())?;
    assert_state(&store, &expected(1), 1, 3)?;
    go.send(()).unwrap();
    let prepared = worker.join().expect("checkpoint worker panic")?;
    store.apply(&suffix2())?;
    store.publish_checkpoint_generation(prepared)?;
    inspect_selected(path, 2, &expected(0))?;
    assert_reclaimed(path)?;
    assert_state(&store, &expected(2), 2, 4)?;
    store.apply(&suffix3())?;
    assert_state(&store, &expected(3), 2, 5)?;
    drop(store);
    for _ in 0..2 {
        let store = Store::open_with_cache(path, 2)?;
        assert_state(&store, &expected(3), 2, 5)?;
        assert_eq!(store.stats().recovered_batches, 3);
    }
    Ok(())
}

fn interrupted_worker(mode: &str) -> io::Result<()> {
    wait_for_parent();
    if mode == "checkpoint-generation-recovery" {
        ARMED.set(true);
        let store = Store::open("db")?;
        step("generation.open_returned", Some(store.stats().sequence));
    } else {
        let publish_only = mode == "checkpoint-generation-publish";
        assert!(publish_only || mode == "checkpoint-generation-writer");
        let mut store = Store::open("db")?;
        ARMED.set(!publish_only);
        let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
        ARMED.set(true);
        store.apply(&suffix1())?;
        step(ACK1, Some(store.stats().sequence));
        let prepared = capture.build()?;
        store.apply(&suffix2())?;
        step(ACK2, Some(store.stats().sequence));
        store.publish_checkpoint_generation(prepared)?;
        store.apply(&suffix3())?;
        step(ACK3, Some(store.stats().sequence));
    }
    panic!("worker must be stopped at a verified boundary");
}

#[test]
fn interrupted_generations_preserve_suffix() -> io::Result<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE) {
        return interrupted_worker(&mode);
    }
    for (boundary, selected, suffix_count, recovery_cut, publish_only) in [
        (BEFORE_ROTATION, 1, 0, false, false),
        ("selector.synced", 1, 0, false, false),
        ("selector.renamed", 1, 0, false, false),
        (AFTER_ROTATION, 1, 0, false, false),
        (ACK1, 1, 1, false, false),
        ("generation.build_started", 1, 1, false, false),
        ("generation.build_complete", 1, 1, false, false),
        (BEFORE_PUBLISH, 1, 2, false, false),
        ("selector.synced", 1, 2, false, true),
        // Process death leaves the rename visible to the next opener, even
        // before the directory sync. Both dependency sets must still exist.
        ("selector.renamed", 2, 2, false, true),
        (AFTER_PUBLISH, 2, 2, false, false),
        (BEFORE_RECLAIM, 2, 2, false, false),
        (AFTER_RECLAIM, 2, 2, false, false),
        (ACK3, 2, 3, false, false),
        (BEFORE_PUBLISH, 1, 2, true, false),
        (AFTER_PUBLISH, 2, 2, true, false),
    ] {
        let d = tempfile::tempdir()?;
        let root = d.path();
        let db = root.join("db");
        drop(seed(&db)?);
        let witness = root.join("witness.jsonl");
        let mut log = File::create_new(&witness)?;
        let mode = if publish_only {
            "checkpoint-generation-publish"
        } else {
            "checkpoint-generation-writer"
        };
        interrupt_named(root, &mut log, mode, boundary, TEST)?;
        let before_recovery_files = artifacts(&db)?;
        if recovery_cut {
            interrupt_named(
                root,
                &mut log,
                "checkpoint-generation-recovery",
                "generation.open_returned",
                TEST,
            )?;
        }
        let events = history(&witness)?;
        let acked = events
            .iter()
            .filter_map(|event| match event["event"].as_str() {
                Some(ACK1 | ACK2 | ACK3) => event["seq"].as_u64(),
                _ => None,
            })
            .collect::<Vec<_>>();
        let last = 2 + suffix_count as u64;
        if boundary == "selector.renamed" && publish_only {
            // No retirement before this new directory entry is durable.
            assert_eq!(
                artifacts(&db)?
                    .iter()
                    .filter(|n| n.ends_with(".pages"))
                    .count(),
                2
            );
            assert!(
                artifacts(&db)?
                    .iter()
                    .filter(|n| n.ends_with(".seg"))
                    .count()
                    >= 2
            );
        }
        assert_eq!(acked, (3..=last).collect::<Vec<_>>(), "{boundary}");
        let mut recovered = Vec::new();
        for _ in 0..2 {
            let store = Store::open(&db)?;
            assert_state(&store, &expected(suffix_count), selected, last)?;
            let stats = store.stats();
            assert_eq!(stats.recovered_batches, last - selected, "{boundary}");
            let digest = digest_ordered(&store.prefix(b"")?)?;
            recovered.push(
                json!({"selected":stats.checkpoint_sequence,"head":stats.sequence,
                "replayed":stats.recovered_batches,"ordered_records_sha256":digest}),
            );
        }
        assert_eq!(recovered[0], recovered[1]);
        let selected_model = if selected == 2 {
            expected(0)
        } else {
            let mut initial = Model::new();
            apply_model(&mut initial, &base());
            initial
        };
        let selected_records_sha256 = inspect_selected(&db, selected, &selected_model)?;
        let leftover = artifacts(&db)?;
        assert!(
            !leftover
                .iter()
                .any(|name| name.ends_with(".staging") || name.ends_with(".next")),
            "recovered store leaked staging files at {boundary}: {leftover:?}"
        );
        let mut store = Store::open(&db)?;
        let mut after = expected(suffix_count);
        let next = [put(b"restart-append", b"must-follow-replayed-suffix")];
        store.apply(&next)?;
        apply_model(&mut after, &next);
        assert_state(&store, &after, selected, last + 1)?;
        drop(store);
        let reopened = Store::open(&db)?;
        assert_state(&reopened, &after, selected, last + 1)?;
        let restart_records_sha256 = digest_ordered(&reopened.prefix(b"")?)?;
        println!(
            "\nCHECKPOINT_CRASH:{}",
            json!({"point":boundary,"selected":selected,
            "last":last,"suffix_acks":acked,"recovery_kill":recovery_cut,"publish_only":publish_only,
            "recovered":recovered,"selected_records_sha256":selected_records_sha256,
            "before_recovery_files":before_recovery_files,"after_recovery_files":leftover,
            "restart_records_sha256":restart_records_sha256,"events":events})
        );
    }
    Ok(())
}

#[test]
fn generations_reclaim_covered_files_and_reject_stale_or_other_store_jobs() -> io::Result<()> {
    let a = tempfile::tempdir()?;
    let b = tempfile::tempdir()?;
    let mut one = seed(a.path())?;
    let mut two = seed(b.path())?;
    one.apply(&[put(b"belongs", b"only-store-one")])?;
    two.apply(&[put(b"belongs", b"only-store-two")])?;
    // Both stores are at the same sequence and at their first capture epoch.
    // The wrong job must be refused even if its sequence and filename fit.
    let wrong = one
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    let correct = two
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    let m_one = read_manifest(a.path())?;
    let m_two = read_manifest(b.path())?;
    assert_eq!(m_one.epoch, m_two.epoch);
    assert_ne!(m_one.store_id, m_two.store_id);
    assert!(two.publish_checkpoint_generation(wrong).is_err());
    two.publish_checkpoint_generation(correct)?;
    assert_eq!(two.try_get(b"belongs")?, Some(b"only-store-two".to_vec()));

    one.abort_checkpoint_generation()?;
    let stale = one
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    one.abort_checkpoint_generation()?;
    let replacement = one
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    assert!(one.publish_checkpoint_generation(stale).is_err());
    one.publish_checkpoint_generation(replacement)?;
    assert_eq!(one.try_get(b"belongs")?, Some(b"only-store-one".to_vec()));
    assert_reclaimed(a.path())?;
    assert_reclaimed(b.path())?;

    let mut model: Model = one.prefix(b"")?.into_iter().collect();
    drop(two);
    assert_eq!(
        Store::open(b.path())?.try_get(b"belongs")?,
        Some(b"only-store-two".to_vec())
    );
    for generation in 0u8..5 {
        let next = [put(b"repeated", &[generation])];
        one.apply(&next)?;
        apply_model(&mut model, &next);
        let at_cut = model.clone();
        let seq = one.stats().sequence;
        let capture = one.begin_checkpoint_generation(CheckpointBudget::default())?;
        let next = [put(b"repeated", &[generation + 10])];
        one.apply(&next)?;
        apply_model(&mut model, &next);
        one.publish_checkpoint_generation(capture.build()?)?;
        inspect_selected(a.path(), seq, &at_cut)?;
        assert_reclaimed(a.path())?;
        drop(one);
        one = Store::open(a.path())?;
        assert_state(&one, &model, seq, seq + 1)?;
    }
    Ok(())
}

fn damage_fixture() -> io::Result<tempfile::TempDir> {
    let d = tempfile::tempdir()?;
    let mut store = seed(d.path())?;
    let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
    store.publish_checkpoint_generation(capture.build()?)?;
    store.apply(&suffix1())?;
    let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
    store.apply(&suffix2())?;
    drop(capture);
    drop(store);
    // Disk now has selected pages@2, mandatory sealed sequence 3 and active
    // sequence 4. Do not recover it before damaging individual components.
    Ok(d)
}

#[test]
fn required_generation_corruption_fails_closed_but_uncommitted_active_tail_is_trimmed(
) -> io::Result<()> {
    for fault in [
        "missing-pages",
        "bad-pages",
        "missing-sealed",
        "truncated-sealed",
        "corrupt-sealed",
        "missing-active",
        "truncated-active",
        "corrupt-active",
    ] {
        let d = damage_fixture()?;
        let m = read_manifest(d.path())?;
        assert_eq!(m.checkpoint.as_ref().unwrap().sequence, 2);
        let sealed = m
            .sealed
            .iter()
            .find(|s| s.first == 3 && s.last == 3)
            .unwrap();
        assert_eq!(m.active.first, 4);
        let path = match fault {
            "missing-pages" | "bad-pages" => checkpoint_path(d.path(), m.checkpoint.unwrap().id),
            "missing-sealed" | "truncated-sealed" | "corrupt-sealed" => {
                wal_path(d.path(), sealed.id)
            }
            _ => wal_path(d.path(), m.active.id),
        };
        let mut bytes = fs::read(&path)?;
        if fault.starts_with("missing") {
            fs::remove_file(&path)?;
        } else {
            if fault.starts_with("truncated") {
                bytes.pop().unwrap();
            } else {
                let i = bytes.len() / 2;
                bytes[i] ^= 0x80;
            }
            fs::write(&path, &bytes)?;
        }
        assert!(Store::open(d.path()).is_err(), "accepted {fault}");
        if fault.starts_with("missing") {
            assert!(
                !path.exists(),
                "recreated missing mandatory component: {fault}"
            );
        } else {
            assert_eq!(
                fs::read(&path)?,
                bytes,
                "modified corrupt evidence: {fault}"
            );
        }
    }

    let d = damage_fixture()?;
    let m = read_manifest(d.path())?;
    let active = wal_path(d.path(), m.active.id);
    let before = fs::read(&active)?;
    let fence = d.path().join("titan.meta");
    let original_fence = fs::read(&fence)?;
    {
        let mut store = Store::open(d.path())?;
        store.apply(&suffix3())?;
    }
    let complete = fs::read(&active)?;
    assert!(complete.starts_with(&before));
    for n in [1, 31, 32, 33, complete.len() - before.len() - 1] {
        let cut = before.len() + n;
        fs::write(&fence, &original_fence)?;
        fs::write(&active, &complete[..cut])?;
        let store = Store::open(d.path())?;
        assert_state(&store, &expected(2), 2, 4)?;
        assert_eq!(store.stats().torn_bytes, n as u64);
        assert_eq!(fs::read(&active)?, before);
    }
    let mut store = Store::open(d.path())?;
    store.apply(&suffix3())?;
    drop(store);
    assert_state(&Store::open(d.path())?, &expected(3), 2, 5)?;
    Ok(())
}

#[test]
fn generation_binding_rejects_valid_but_unselected_components() -> io::Result<()> {
    for component in ["selector", "checkpoint", "sealed", "active"] {
        let d = damage_fixture()?;
        let other = damage_fixture()?;
        let m = read_manifest(d.path())?;
        let n = read_manifest(other.path())?;
        let source = other.path();
        let target = d.path();
        let (from, to) = match component {
            "selector" => (source.join("titan.pages"), target.join("titan.pages")),
            "checkpoint" => {
                let c = m.checkpoint.unwrap();
                let to = checkpoint_path(target, c.id);
                // Construct a correctly framed and checksummed page file at
                // the same sequence and length but with different semantics.
                let from = source.join("valid-unselected.pages");
                let mut builder = crate::storage::pages::Builder::create(&from, c.sequence)?;
                let mut alternative = expected(0);
                alternative.insert(b"existing".to_vec(), b"fake!!".to_vec());
                for (key, value) in alternative {
                    builder.push(&key, &value)?;
                }
                builder.finish()?;
                assert_eq!(fs::metadata(&from)?.len(), fs::metadata(&to)?.len());
                assert_eq!(Snapshot::open(&from, 2)?.0.seq, c.sequence);
                (from, to)
            }
            "sealed" => (
                wal_path(source, n.sealed.last().unwrap().id),
                wal_path(target, m.sealed.last().unwrap().id),
            ),
            "active" => (wal_path(source, n.active.id), wal_path(target, m.active.id)),
            _ => unreachable!(),
        };
        let bytes = fs::read(&from)?;
        assert_eq!(bytes.len() as u64, fs::metadata(&to)?.len());
        assert_ne!(bytes, fs::read(&to)?);
        fs::write(&to, &bytes)?;
        assert!(
            Store::open(target).is_err(),
            "accepted unselected {component}"
        );
        assert_eq!(fs::read(&to)?, bytes, "modified evidence: {component}");
    }
    Ok(())
}

#[test]
fn over_budget_worker_cannot_select_partial_pages_or_lose_the_durable_prefix() -> io::Result<()> {
    let d = tempfile::tempdir()?;
    let mut store = seed(d.path())?;
    let limited = CheckpointBudget {
        max_staging_bytes: 4096,
        ..CheckpointBudget::default()
    };
    let capture = store.begin_checkpoint_generation(limited)?;
    store.apply(&suffix1())?;
    let error = match capture.build() {
        Ok(_) => panic!("worker produced a checkpoint larger than its staging budget"),
        Err(e) => e,
    };
    assert!(error.to_string().contains("budget"), "{error}");
    assert_state(&store, &expected(1), 1, 3)?;
    store.abort_checkpoint_generation()?;
    store.apply(&suffix2())?;
    drop(store);
    let mut store = Store::open(d.path())?;
    assert_state(&store, &expected(2), 1, 4)?;
    let retry = store
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    store.publish_checkpoint_generation(retry)?;
    inspect_selected(d.path(), 4, &expected(2))?;
    assert_reclaimed(d.path())?;
    drop(store);
    assert_state(&Store::open(d.path())?, &expected(2), 4, 4)
}

#[test]
fn segment_cap_and_bounded_publication_leave_foreground_writes_available() -> io::Result<()> {
    let d = tempfile::tempdir()?;
    let mut store = seed(d.path())?;
    let mut model = expected(0);
    let mut cut_model = model.clone();
    for i in 0..MAX_SEALED {
        // Emulate multiple abandoned attempts, one acknowledged write between
        // each. The selector may seal at most MAX_SEALED segment descriptors.
        let capture = store.begin_checkpoint_generation(CheckpointBudget::default())?;
        drop(capture);
        cut_model = model.clone();
        let change = [put(b"bounded-generation-loop", &[i as u8])];
        store.apply(&change)?;
        apply_model(&mut model, &change);
    }
    let before = read_manifest(d.path())?;
    assert_eq!(before.sealed.len(), MAX_SEALED);
    let cut = before.active.first - 1;
    let limit = CheckpointBudget {
        max_suffix_frames: 1,
        ..CheckpointBudget::default()
    };
    let prepared = store.begin_checkpoint_generation(limit)?.build()?;
    let change = [put(b"while-at-segment-cap", b"foreground-acknowledged")];
    store.apply(&change)?;
    apply_model(&mut model, &change);
    let error = store.publish_checkpoint_generation(prepared).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert!(error.to_string().contains("suffix frame limit"), "{error}");
    assert_eq!(read_manifest(d.path())?, before);
    assert_state(&store, &model, 1, cut + 2)?;

    // The failed maintenance attempt did not poison the store or block
    // appends. A later maintenance attempt with sufficient headroom can
    // select the bounded older cut and still retain all three new writes.
    let next = [put(b"after-suffix-refusal", b"foreground-still-available")];
    store.apply(&next)?;
    apply_model(&mut model, &next);
    let prepared = store
        .begin_checkpoint_generation(CheckpointBudget::default())?
        .build()?;
    let result = store.publish_checkpoint_generation(prepared)?;
    assert_eq!(result.checkpoint_sequence, cut);
    assert_eq!(result.durable_sequence, cut + 3);
    assert_eq!(result.retained_suffix_frames, 3);
    assert_reclaimed(d.path())?;
    inspect_selected(d.path(), cut, &cut_model)?;
    drop(store);
    assert_state(&Store::open(d.path())?, &model, cut, cut + 3)
}
