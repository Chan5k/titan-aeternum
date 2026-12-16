//! Build a checkpoint at the exact end of a sealed WAL prefix. The worker
//! needs only an immutable descriptor and pinned files, never a Store, live
//! index, active segment or publication right. The owner alone selects it.
use super::checkpoint_error::{cleanup as cleanup_failure, output};
use super::generation_manifest::{checkpoint_path, wal_path, Checkpoint, Manifest};
use super::{invalid, pages, wal, Entry, Snapshot, Tree};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

/// Explicit failure limits, not an allocator or an RSS guarantee. Replay
/// retains one frame, distinct keys (including tombstones) and latest values.
/// Merge buffers one base record plus a two-page cache. Only validation
/// builds the new index; the prefix map has already been consumed by then.
#[derive(Clone, Copy, Debug)]
pub struct CheckpointBudget {
    /// Sealed WAL files, including segment and frame headers and footers.
    pub max_prefix_bytes: u64,
    pub max_frames: u64,
    /// Serialized batch payload, capped independently by the WAL format.
    pub max_frame_bytes: usize,
    /// Any one base or WAL value (also applies to overwritten values).
    pub max_value_bytes: usize,
    pub max_changed_keys: usize,
    /// Peak sum of distinct key lengths and latest non-deleted value lengths.
    pub max_changed_bytes: usize,
    /// Estimated cost of the new clean index at the captured sequence.
    pub max_index_bytes: usize,
    /// Physical output length including metadata and page padding.
    pub max_staging_bytes: u64,
    pub max_suffix_bytes: u64,
    pub max_suffix_frames: u64,
    pub max_suffix_effects: usize,
}

impl Default for CheckpointBudget {
    fn default() -> Self {
        Self {
            max_prefix_bytes: 256 << 20,
            max_frames: 262_144,
            max_frame_bytes: 16 << 20,
            max_value_bytes: 16 << 20,
            max_changed_keys: 262_144,
            max_changed_bytes: 128 << 20,
            max_index_bytes: 512 << 20,
            max_staging_bytes: 2 << 30,
            max_suffix_bytes: 16 << 20,
            max_suffix_frames: 4096,
            max_suffix_effects: 32_768,
        }
    }
}

pub(super) struct Prepared {
    pub(super) checkpoint: Checkpoint,
    pub(super) snapshot: Snapshot,
    pub(super) index: Tree<Entry>,
    stamp: fs::Metadata,
}

#[cfg(unix)]
fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    b.is_file() && a.dev() == b.dev() && a.ino() == b.ino()
}

// Non-Unix builds can exercise the page format but cannot enable generations.
#[cfg(not(unix))]
fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    b.is_file() && a.created().ok() == b.created().ok()
}

// True only if this call actually unlinked the matching, unselected file.
fn discard_matching(stamp: &fs::Metadata, path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if same_file(stamp, &meta) => fs::remove_file(path).map(|_| true),
        Ok(_) => Err(invalid("staging path now belongs to another file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

impl Prepared {
    /// Constant-time pre-publication check against the synced writer's
    /// identity. The Snapshot pins its inode. This assumes an exclusively
    /// owned local directory: timestamps cannot authenticate hostile writes
    /// or close a race with external modifications after this check.
    pub(super) fn verify_staging(&self, path: &Path) -> io::Result<()> {
        let current = fs::symlink_metadata(path)?;
        if !same_file(&self.stamp, &current)
            || current.len() != self.checkpoint.length
            || current.modified()? != self.stamp.modified()?
        {
            return Err(invalid("staged checkpoint replaced or changed"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if current.nlink() != 1
                || current.ctime() != self.stamp.ctime()
                || current.ctime_nsec() != self.stamp.ctime_nsec()
            {
                return Err(invalid("staged checkpoint metadata changed"));
            }
        }
        Ok(())
    }

    pub(super) fn discard_staging(&self, path: &Path) -> io::Result<bool> {
        discard_matching(&self.stamp, path)
    }
}

pub(super) fn staging_path(dir: &Path, id: u64) -> PathBuf {
    checkpoint_path(dir, id).with_extension("staging")
}

fn check_cancelled(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Acquire) {
        Err(super::CheckpointFailure::Cancelled
            .error(io::ErrorKind::Interrupted, "checkpoint cancelled"))
    } else {
        Ok(())
    }
}

pub(super) fn file_sha256(path: &Path) -> io::Result<[u8; 32]> {
    hash_file(path, &AtomicBool::new(false))
}

fn hash_file(path: &Path, cancelled: &AtomicBool) -> io::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut file = File::open(path)?;
    let mut buffer = [0; 65536];
    loop {
        check_cancelled(cancelled)?;
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => digest.update(&buffer[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(digest.finalize().into())
}

type Changes = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

fn read_changes(
    dir: &Path,
    capture: &Manifest,
    budget: &CheckpointBudget,
    cancelled: &AtomicBool,
) -> io::Result<Changes> {
    let mut bytes_remaining = budget.max_prefix_bytes;
    let mut frames_remaining = budget.max_frames;
    // Manifest::validate proved these ranges inclusive, nonempty and
    // contiguous. Reject an oversized capture before opening any segment.
    for segment in &capture.sealed {
        bytes_remaining = bytes_remaining.checked_sub(segment.length).ok_or_else(|| {
            super::checkpoint_error::budget("checkpoint prefix byte budget exceeded")
        })?;
        frames_remaining = frames_remaining
            .checked_sub(segment.last - segment.first + 1)
            .ok_or_else(|| {
                super::checkpoint_error::budget("checkpoint frame count budget exceeded")
            })?;
    }
    let mut changes = Changes::new();
    let mut retained = 0usize;
    for segment in &capture.sealed {
        check_cancelled(cancelled)?;
        wal::scan_segment(
            &wal_path(dir, segment.id),
            capture.store_id,
            segment.id,
            segment.first,
            Some((segment.last, segment.length)),
            budget.max_frame_bytes,
            |_, data| {
                wal::visit_batch(data, |key, value| {
                    check_cancelled(cancelled)?;
                    let len = value.map_or(0, <[u8]>::len);
                    if len > budget.max_value_bytes {
                        return Err(super::checkpoint_error::budget(
                            "checkpoint value byte budget exceeded",
                        ));
                    }
                    // Release an old payload before copying its replacement.
                    // Tombstones must survive even if no base value is known.
                    if let Some(old) = changes.remove(key) {
                        retained -= key.len() + old.as_ref().map_or(0, Vec::len);
                    }
                    if changes.len() >= budget.max_changed_keys {
                        return Err(super::checkpoint_error::budget(
                            "checkpoint distinct key budget exceeded",
                        ));
                    }
                    retained = retained
                        .checked_add(key.len() + len)
                        .filter(|&n| n <= budget.max_changed_bytes)
                        .ok_or_else(|| {
                            super::checkpoint_error::budget(
                                "checkpoint changed byte budget exceeded",
                            )
                        })?;
                    changes.insert(key.to_vec(), value.map(<[u8]>::to_vec));
                    Ok(())
                })
            },
        )?;
    }
    Ok(changes)
}

// Use length delimiters so empty and binary keys/values cannot alias.
fn hash_record(digest: &mut Sha256, key: &[u8], value: &[u8]) {
    digest.update((key.len() as u64).to_le_bytes());
    digest.update(key);
    digest.update((value.len() as u64).to_le_bytes());
    digest.update(value);
}

// Estimate slack for the B+ leaf slot / branch overhead and a second copy
// of the bounded page key as an internal fence. Not an allocation counter.
pub(super) fn estimated_index_charge(key: &[u8]) -> usize {
    256 + key.len() * 2
}

fn merge(
    dir: &Path,
    base: Option<Checkpoint>,
    changes: Changes,
    max_value: usize,
    cancelled: &AtomicBool,
    mut emit: impl FnMut(&[u8], &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let mut edits = changes.into_iter().peekable();
    if let Some(cp) = base {
        let path = checkpoint_path(dir, cp.id);
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || meta.len() != cp.length || hash_file(&path, cancelled)? != cp.sha256 {
            return Err(invalid("invalid checkpoint base file or digest"));
        }
        let base = Snapshot::scan(&path, 2, Some(max_value), |key, value, _| {
            check_cancelled(cancelled)?;
            while let Some((new_key, change)) = edits.next_if(|(k, _)| k < &key) {
                check_cancelled(cancelled)?;
                if let Some(bytes) = change {
                    emit(&new_key, &bytes)?;
                }
            }
            match edits.next_if(|(k, _)| k == &key) {
                Some((_, None)) => Ok(()),
                Some((_, Some(bytes))) => emit(&key, &bytes),
                None => emit(&key, value),
            }
        })?;
        if base.seq != cp.sequence {
            return Err(invalid("checkpoint base sequence mismatch"));
        }
    }
    for (key, change) in edits {
        check_cancelled(cancelled)?;
        if let Some(value) = change {
            emit(&key, &value)?;
        }
    }
    Ok(())
}

// Arm only after create_new succeeds. An orphan from another attempt is
// never overwritten or removed on collision. Drop also covers unwinding.
struct Cleanup<'a> {
    path: Option<&'a Path>,
    created: File,
}

/// Bound failed attempts: a retry is safe only when this attempt's new,
/// unselected file was removed and that deletion was made durable. Never
/// remove another owner's file or a reopened replacement.
pub(super) fn discard_created(file: &File, path: &Path) -> io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| invalid("missing artifact directory"))?;
    file.metadata()
        .and_then(|stamp| discard_matching(&stamp, path))
        .and_then(|removed| {
            if removed {
                super::sync_directory(dir)
            } else {
                Ok(())
            }
        })
        .map_err(cleanup_failure)
}

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        if let (Some(path), Ok(stamp)) = (self.path, self.created.metadata()) {
            let _ = discard_matching(&stamp, path);
        }
    }
}

pub(super) fn build(
    dir: &Path,
    capture: &Manifest,
    id: u64,
    budget: &CheckpointBudget,
    cache_limit: usize,
    cancelled: &AtomicBool,
) -> io::Result<Prepared> {
    capture.validate()?;
    if id == 0 || capture.checkpoint.is_some_and(|base| id == base.id) {
        return Err(invalid("invalid or reused checkpoint id"));
    }
    let sequence = capture.active.first - 1;
    check_cancelled(cancelled)?;
    #[cfg(test)]
    super::phase5_failpoints::at("generation.build_started");
    let changes = read_changes(dir, capture, budget, cancelled)?;
    check_cancelled(cancelled)?;
    let path = staging_path(dir, id);
    let mut cleanup = Cleanup {
        path: Some(&path),
        created: File::create_new(&path).map_err(output)?,
    };
    let result = (|| {
        let mut builder = pages::Builder::bounded(
            cleanup.created.try_clone().map_err(output)?,
            sequence,
            budget.max_staging_bytes,
        )
        .map_err(output)?;
        let mut expected = Sha256::new();
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        let mut first_record = true;
        merge(
            dir,
            capture.checkpoint,
            changes,
            budget.max_value_bytes,
            cancelled,
            |key, value| {
                builder.push(key, value).map_err(output)?;
                #[cfg(feature = "velocity-checkpoint-test-hooks")]
                if std::mem::take(&mut first_record) {
                    super::generation_test_hooks::pause("pause", "paused", || {
                        check_cancelled(cancelled)
                    })?;
                }
                #[cfg(test)]
                super::phase5_failpoints::checkpoint_generation::builder_gate();
                hash_record(&mut expected, key, value);
                Ok(())
            },
        )?;
        check_cancelled(cancelled)?;
        builder.finish().map_err(output)?;
        let stamp = cleanup.created.metadata().map_err(output)?;

        // Re-open the synced bytes. Check page integrity, ordering, exact
        // sequence and logical record stream before handing the index to the
        // owner. No change map or reference to the old generation remains.
        let mut index = Tree::new();
        let mut index_remaining = budget.max_index_bytes;
        let mut actual = Sha256::new();
        let snapshot = Snapshot::scan(
            &path,
            cache_limit,
            Some(budget.max_value_bytes),
            |key, value, location| {
                check_cancelled(cancelled)?;
                index_remaining = index_remaining
                    .checked_sub(estimated_index_charge(&key))
                    .ok_or_else(|| {
                        super::checkpoint_error::budget("checkpoint index byte budget exceeded")
                    })?;
                hash_record(&mut actual, &key, value);
                index.put(key, Entry::Clean(location));
                Ok(())
            },
        )?;
        if snapshot.seq != sequence || actual.finalize() != expected.finalize() {
            return Err(invalid("rebuilt checkpoint does not match merged records"));
        }
        let checkpoint = Checkpoint {
            id,
            sequence,
            length: snapshot.pages * pages::SIZE as u64,
            sha256: hash_file(&path, cancelled)?,
        };
        #[cfg(test)]
        super::phase5_failpoints::at("generation.build_complete");
        check_cancelled(cancelled)?;
        let ready = Prepared {
            checkpoint,
            snapshot,
            index,
            stamp,
        };
        ready.verify_staging(&path)?;
        Ok(ready)
    })();
    cleanup.path = None;
    if let Err(original) = &result {
        let cleanup_result = discard_created(&cleanup.created, &path);
        // Never turn a damaged selected input into a nonfatal cleanup
        // refusal just because unlinking the private output also failed.
        if !super::CheckpointFailure::classify(original, false).is_fatal() {
            cleanup_result?;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::generation_manifest::{Active, Sealed};
    use crate::storage::BatchOp;
    use tempfile::tempdir;

    const STORE: [u8; 16] = [9; 16];

    fn segment(dir: &Path, id: u64, seq: u64, ops: &[BatchOp]) -> io::Result<Sealed> {
        let mut file = wal::create_segment(&wal_path(dir, id), STORE, id, seq)?;
        wal::append(&mut file, seq, &wal::serialize(ops)?)?;
        Ok(Sealed {
            id,
            first: seq,
            last: seq,
            length: file.metadata()?.len(),
        })
    }

    fn capture(checkpoint: Option<Checkpoint>, sealed: Vec<Sealed>) -> Manifest {
        let last = sealed.last().unwrap();
        let active = Active {
            id: last.id + 1,
            first: last.last + 1,
        };
        Manifest {
            store_id: STORE,
            epoch: 1,
            checkpoint,
            sealed,
            active,
        }
    }

    #[test]
    fn stream_merge_preserves_empty_binary_and_overflow_rows_at_s() -> io::Result<()> {
        let tmp = tempdir()?;
        let dir = tmp.path();
        let path = checkpoint_path(dir, 1);
        let mut base = pages::Builder::create(&path, 8)?;
        let overflow = vec![0xFD; pages::SIZE * 2 + 19];
        base.push(&[0], b"old")?;
        base.push(b"b", b"delete")?;
        base.push(b"c", &overflow)?;
        base.push(b"z", b"")?;
        base.finish()?;
        let cp = Checkpoint {
            id: 1,
            sequence: 8,
            length: path.metadata()?.len(),
            sha256: file_sha256(&path)?,
        };
        let a = segment(
            dir,
            5,
            9,
            &[
                (b"b".to_vec(), None),
                (vec![0], Some(vec![1])),
                (vec![], Some(vec![])),
                (b"e".to_vec(), Some(vec![7])),
            ],
        )?;
        let b = segment(
            dir,
            6,
            10,
            &[
                (vec![0], None),
                (vec![0], Some(vec![0xFF])),
                (b"e".to_vec(), None),
                (b"d".to_vec(), Some(vec![3])),
                (vec![0xFF], Some(overflow.clone())),
            ],
        )?;
        // A valid active segment changes keys again. Its effects must never
        // appear in a construction pinned to the end of the sealed prefix.
        segment(
            dir,
            7,
            11,
            &[(b"c".to_vec(), None), (vec![0], Some(vec![9]))],
        )?;
        let input = capture(Some(cp), vec![a, b]);
        let result = build(
            dir,
            &input,
            2,
            &CheckpointBudget::default(),
            1,
            &AtomicBool::new(false),
        )?;
        assert_eq!(result.checkpoint.sequence, 10);
        assert_eq!(result.snapshot.seq, 10);
        assert_eq!(result.index.len, 6);
        for (key, value) in [
            (&b""[..], &b""[..]),
            (&[0], &[0xFF]),
            (b"c", &overflow),
            (b"d", &[3]),
            (b"z", b""),
            (&[0xFF], &overflow),
        ] {
            let Some(Entry::Clean(here)) = result.index.get(key) else {
                panic!("missing clean key: {key:?}");
            };
            assert_eq!(result.snapshot.read(key, *here)?, value);
        }
        assert!(result.index.get(b"b").is_none());
        assert!(result.index.get(b"e").is_none());
        assert_eq!(
            result.checkpoint.sha256,
            file_sha256(&staging_path(dir, 2))?
        );
        assert!(!checkpoint_path(dir, 2).exists());
        assert_eq!(file_sha256(&path)?, cp.sha256);

        let bad = |capture: &Manifest, budget: CheckpointBudget| {
            assert!(build(dir, capture, 3, &budget, 1, &AtomicBool::new(false)).is_err());
            assert!(!staging_path(dir, 3).exists());
        };
        let mut wrong_hash = input.clone();
        wrong_hash.checkpoint.as_mut().unwrap().sha256[0] ^= 1;
        bad(&wrong_hash, CheckpointBudget::default());
        let mut wrong_sequence = input.clone();
        let other = checkpoint_path(dir, 4);
        pages::Builder::create(&other, 7)?.finish()?;
        // A structurally valid capture and matching file digest are not
        // enough: the selected base must itself report sequence eight.
        wrong_sequence.checkpoint = Some(Checkpoint {
            id: 4,
            sequence: 8,
            length: other.metadata()?.len(),
            sha256: file_sha256(&other)?,
        });
        bad(&wrong_sequence, CheckpointBudget::default());
        let base_only = Manifest {
            store_id: STORE,
            epoch: 1,
            checkpoint: Some(cp),
            active: Active { id: 5, first: 9 },
            sealed: vec![],
        };
        bad(
            &base_only,
            CheckpointBudget {
                max_value_bytes: overflow.len() - 1,
                ..Default::default()
            },
        );
        Ok(())
    }

    #[test]
    fn seeded_mixed_prefix_matches_ordered_reference_at_every_cut() -> io::Result<()> {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        let tmp = tempdir()?;
        let dir = tmp.path();
        let mut rng = StdRng::seed_from_u64(0x350f_cafe);
        let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();
        let mut sealed = Vec::new();
        for seq in 1..=8 {
            let mut ops = Vec::new();
            if seq == 8 {
                ops.extend(model.keys().map(|key| (key.clone(), None)));
            } else {
                // A maximum length key leaves no room in its initial cell
                // for data. The first value byte lives on the next page.
                ops.push((vec![0xfe; pages::KEY_LIMIT], Some(vec![seq as u8])));
                for _ in 0..256 {
                    let key = rng.gen_range(0..512u16).to_be_bytes().to_vec();
                    let value = match rng.gen_range(0..20) {
                        0..=4 => None,
                        5..=7 => Some(vec![]),
                        8 => Some(vec![rng.gen(); pages::SIZE + 17]),
                        _ => Some(vec![rng.gen(); rng.gen_range(1..40)]),
                    };
                    ops.push((key, value));
                }
            }
            sealed.push(segment(dir, seq, seq, &ops)?);
            for (key, effect) in ops {
                if let Some(value) = effect {
                    model.insert(key, value);
                } else {
                    model.remove(&key);
                }
            }
            let ready = build(
                dir,
                &capture(None, sealed.clone()),
                seq,
                &Default::default(),
                1,
                &AtomicBool::new(false),
            )?;
            assert_eq!(ready.snapshot.seq, seq);
            assert_eq!(ready.index.len, model.len());
            let mut actual = Vec::new();
            ready.index.visit::<io::Error>(b"", None, |key, entry| {
                let Entry::Clean(here) = entry else {
                    panic!("dirty key in clean snapshot");
                };
                actual.push((key.to_vec(), ready.snapshot.read(key, *here)?));
                Ok(())
            })?;
            assert!(
                actual.iter().map(|(k, v)| (k, v)).eq(&model),
                "wrong merge at sequence {seq}"
            );
            if seq == 8 {
                assert!(model.is_empty());
                assert_eq!(ready.snapshot.pages, 1);
            }
        }
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn rejects_modified_stage_and_stale_drop_preserves_replacement() -> io::Result<()> {
        use std::io::Write;
        let tmp = tempdir()?;
        let dir = tmp.path();
        let log = segment(dir, 1, 1, &[(b"a".to_vec(), Some(vec![1]))])?;
        let input = capture(None, vec![log]);
        let path = staging_path(dir, 1);
        let ready = build(
            dir,
            &input,
            1,
            &Default::default(),
            1,
            &AtomicBool::new(false),
        )?;
        ready.verify_staging(&path)?;
        let bytes = fs::read(&path)?;
        // Same inode, same length, changed bytes. Set mtime deliberately
        // rather than depending on the test filesystem's clock resolution.
        let mut writer = File::options().write(true).open(&path)?;
        writer.write_all(b"X")?;
        writer.set_modified(std::time::UNIX_EPOCH)?;
        writer.sync_all()?;
        assert!(ready.verify_staging(&path).is_err());
        let next = dir.join("other");
        fs::write(&next, &bytes)?;
        fs::rename(&next, &path)?;
        assert!(ready.verify_staging(&path).is_err());
        assert!(ready.discard_staging(&path).is_err());
        assert_eq!(fs::read(&path)?, bytes);
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn store_refuses_stage_substitution_and_retired_owner_cannot_unlink_reused_path(
    ) -> io::Result<()> {
        use crate::storage::{Store, SNAPSHOT};

        let tmp = tempdir()?;
        let dir = tmp.path();
        let find_stage = || -> io::Result<PathBuf> {
            let paths = fs::read_dir(dir)?
                .map(|entry| entry.map(|e| e.path()))
                .collect::<io::Result<Vec<_>>>()?;
            let mut staging = paths
                .into_iter()
                .filter(|p| p.extension().is_some_and(|ext| ext == "staging"));
            let path = staging.next().expect("build produced no staging file");
            assert!(staging.next().is_none());
            Ok(path)
        };
        let mut store = Store::open(dir)?;
        store.apply(&[(b"base".to_vec(), Some(vec![1]))])?;
        store.enable_checkpoint_generations()?;
        store.apply(&[(b"cut".to_vec(), Some(vec![2]))])?;
        let prepared = store
            .begin_checkpoint_generation(Default::default())?
            .build()?;
        store.apply(&[(b"tail".to_vec(), Some(vec![3]))])?;
        let selector = fs::read(dir.join(SNAPSHOT))?;
        let stage = find_stage()?;
        let bytes = fs::read(&stage)?;
        // A byte-identical copy has the right size, digest and sequence but
        // is not the file pinned by the worker's open Snapshot.
        let replacement = dir.join("replacement");
        fs::write(&replacement, &bytes)?;
        fs::rename(&replacement, &stage)?;
        assert!(store.publish_checkpoint_generation(prepared).is_err());
        assert_eq!(fs::read(&stage)?, bytes);
        assert_eq!(fs::read(dir.join(SNAPSHOT))?, selector);
        store.apply(&[(b"later".to_vec(), Some(vec![4]))])?;
        let expected = store.prefix(b"")?;
        assert_eq!(expected.len(), 4);
        drop(store);

        let mut reopened = Store::open(dir)?;
        assert_eq!(reopened.prefix(b"")?, expected);
        let retired = reopened
            .begin_checkpoint_generation(Default::default())?
            .build()?;
        let reused = find_stage()?;
        let new_bytes = fs::read(&reused)?;
        drop(reopened);
        let mut owner = Store::open(dir)?;
        assert!(!reused.exists(), "orphan should have been reclaimed");
        fs::write(&reused, &new_bytes)?;
        drop(retired);
        assert_eq!(fs::read(&reused)?, new_bytes);
        let fresh = owner
            .begin_checkpoint_generation(Default::default())?
            .build()?;
        owner.publish_checkpoint_generation(fresh)?;
        drop(owner);
        assert_eq!(Store::open(dir)?.prefix(b"")?, expected);
        Ok(())
    }

    #[test]
    fn exact_replay_and_output_budgets_fail_without_partial_publication() -> io::Result<()> {
        let tmp = tempdir()?;
        let dir = tmp.path();
        let ops = [
            (b"a".to_vec(), Some(vec![1, 2])),
            (b"a".to_vec(), Some(vec![3, 4])),
            (b"b".to_vec(), None),
        ];
        let sealed = segment(dir, 1, 1, &ops)?;
        let input = capture(None, vec![sealed]);
        let limits = CheckpointBudget {
            max_prefix_bytes: sealed.length,
            max_frames: 1,
            max_frame_bytes: wal::serialize(&ops)?.len(),
            max_value_bytes: 2,
            max_changed_keys: 2,
            max_changed_bytes: 4, // two key bytes, latest two value bytes
            max_index_bytes: estimated_index_charge(b"a"),
            max_staging_bytes: 2 * pages::SIZE as u64,
            ..Default::default()
        };
        let run =
            |budget: CheckpointBudget| build(dir, &input, 1, &budget, 1, &AtomicBool::new(false));
        let path = staging_path(dir, 1);
        assert!(build(dir, &input, 1, &limits, 1, &AtomicBool::new(true)).is_err());
        assert!(!path.exists());
        macro_rules! one_less {
            ($field:ident) => {{
                let mut smaller = limits;
                smaller.$field -= 1;
                assert!(run(smaller).is_err(), "ignored {}", stringify!($field));
                assert!(!path.exists(), "leaked stage for {}", stringify!($field));
            }};
        }
        one_less!(max_prefix_bytes);
        one_less!(max_frames);
        one_less!(max_frame_bytes);
        one_less!(max_value_bytes);
        one_less!(max_changed_keys);
        one_less!(max_changed_bytes);
        one_less!(max_index_bytes);
        one_less!(max_staging_bytes);
        let ready = run(limits)?;
        assert_eq!(ready.checkpoint.length, limits.max_staging_bytes);
        assert_eq!(ready.index.len, 1);
        assert!(run(limits).is_err());
        assert_eq!(file_sha256(&path)?, ready.checkpoint.sha256);
        Ok(())
    }
}
