//! Retirement is move-only. The serving actor must reserve one slot before
//! capture and transfer *every* outcome to the retirement worker, including
//! failed suffix replays. The synchronous wrapper deliberately reclaims inline.
use super::*;

#[derive(Clone, Copy, Debug)]
pub struct CheckpointStatus {
    /// Across the entire selected WAL chain; excludes segment headers.
    pub wal_bytes: u64,
    pub sequence: u64,
    pub checkpoint_sequence: u64,
    pub poisoned: bool,
    pub generations_enabled: bool,
    /// Unverified orphan deletion suspends only further maintenance.
    pub cleanup_pending: bool,
    /// Conservative variable ownership charge, not process RSS.
    pub retirement_bytes: u64,
    cache_limit: usize,
}

// Saturate to refusal. No tree, dirty-key or page-cache traversal on the actor.
// With FANOUT=32 and MIN=16, Vec slack after split/redistribution plus
// internal child/fence slots fit within 512 B per live key on 64-bit targets.
// An internal separator duplicates a leaf key at most once. Dirty key copies
// and latest values together are bounded by bytes in all retained WAL frames.
// HashSet capacity gets a separate slot + control/allocator allowance. Charge
// the whole configured page pool, and 64 KiB for the small root, selector,
// descriptors, paths and empty-collection overhead. This is a conservative
// admission model for owned data, NOT an allocator or process memory cap.
fn fixed(cache: usize) -> u64 {
    (64_u64 << 10).saturating_add((cache as u64).saturating_mul(pages::SIZE as u64 + 512))
}

fn inventory(index: &Tree<Entry>, dirty: &HashSet<Vec<u8>>, wal: u64, cache: usize) -> u64 {
    fixed(cache)
        .saturating_add((index.len as u64).saturating_mul(512))
        .saturating_add((index.key_bytes as u64).saturating_mul(2))
        .saturating_add(wal)
        .saturating_add((dirty.capacity() as u64).saturating_mul(64))
}

impl CheckpointStatus {
    /// Charge the larger of the retiring live state and any rejected builder
    /// output. Recheck before publication: the live index can grow at any time
    /// during the build. If it no longer fits, retire only the prepared image.
    pub fn reservation_bytes(&self, budget: &CheckpointBudget) -> u64 {
        // A clean index costs 256 + 2*key.len() per builder charge. Double
        // that for the retirement charge. Each replay effect can add one new
        // tree slot and a dirty-set entry (including growth slack); up to
        // three copies of all suffix bytes cover keys, fences and WAL data.
        let rejected = fixed(self.cache_limit)
            .saturating_add((budget.max_index_bytes as u64).saturating_mul(2))
            .saturating_add((budget.max_suffix_effects as u64).saturating_mul(768))
            .saturating_add(budget.max_suffix_bytes.saturating_mul(3));
        self.retirement_bytes.max(rejected)
    }
}

impl Store {
    pub fn checkpoint_status(&self) -> CheckpointStatus {
        CheckpointStatus {
            wal_bytes: self.recovery.bytes,
            sequence: self.recovery.sequence,
            checkpoint_sequence: self.snapshot.as_ref().map_or(0, |s| s.seq),
            poisoned: self.poisoned,
            generations_enabled: self.generation.is_some(),
            cleanup_pending: self.checkpoint_cleanup_pending(),
            retirement_bytes: inventory(
                &self.index,
                &self.dirty,
                self.recovery.bytes,
                self.cache_limit,
            ),
            cache_limit: self.cache_limit,
        }
    }

    /// Read-only mode preflight; recovery under the owner lock remains the
    /// authority. Missing selectors alongside generation artifacts fail closed.
    pub fn has_checkpoint_generations(path: &Path) -> io::Result<bool> {
        if !path.try_exists()? {
            return Ok(false);
        }
        Ok(Manifest::read(path)?.is_some())
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RetirementReport {
    pub reclaimed_files: usize,
    pub cleanup_pending: bool,
    /// Dropping dirty records, index and snapshot; excludes file cleanup.
    pub destruction_ns: u64,
    /// Obsolete/staged file cleanup and any associated directory barrier.
    pub cleanup_ns: u64,
}

fn elapsed_ns(start: std::time::Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

enum State {
    Rejected(PreparedCheckpoint),
    Published {
        index: Tree<Entry>,
        snapshot: Option<Snapshot>,
        old: Manifest,
        dir: PathBuf,
        // Fence the retiring paths against cleanup/reuse, including across
        // owner close/reopen. Foreground access does not require this lock.
        worker: WorkerLock,
    },
}

#[must_use = "transfer to the retirement worker, including on publication error"]
pub struct CheckpointRetirement {
    state: State,
    dirty: HashSet<Vec<u8>>,
    wal_bytes: u64,
    cache_limit: usize,
    swap_ns: u64,
}

impl PreparedCheckpoint {
    /// Stale, cancelled or over-budget candidate. Never selects its pages.
    pub fn into_retirement(self) -> CheckpointRetirement {
        CheckpointRetirement {
            cache_limit: self.cache_limit,
            state: State::Rejected(self),
            dirty: HashSet::new(),
            wal_bytes: 0,
            swap_ns: 0,
        }
    }
}

impl CheckpointRetirement {
    pub fn bytes(&self) -> u64 {
        let index = match &self.state {
            State::Rejected(prepared) => {
                &prepared.output.as_ref().expect("unselected output").index
            }
            State::Published { index, .. } => index,
        };
        inventory(index, &self.dirty, self.wal_bytes, self.cache_limit)
    }

    pub fn runtime_swap_ns(&self) -> u64 {
        self.swap_ns
    }

    pub(super) fn publication_parts(
        &mut self,
    ) -> (&mut PreparedCheckpoint, &mut HashSet<Vec<u8>>, &mut u64) {
        let State::Rejected(prepared) = &mut self.state else {
            unreachable!("publication consumes a fresh retirement");
        };
        (prepared, &mut self.dirty, &mut self.wal_bytes)
    }

    /// Called only after the selector barrier. No fallible work or walks here.
    pub(super) fn swap(
        &mut self,
        store: &mut Store,
        layout: Manifest,
        worker: WorkerLock,
        retained_bytes: u64,
    ) {
        let start = std::time::Instant::now();
        let State::Rejected(prepared) = &mut self.state else {
            unreachable!("a checkpoint can be selected only once");
        };
        let Prepared {
            snapshot,
            mut index,
            ..
        } = prepared
            .output
            .take()
            .expect("validated prepared checkpoint");
        index.splits = store.index.splits;
        index.merges = store.index.merges;
        std::mem::swap(&mut store.dirty, &mut self.dirty);
        self.wal_bytes = std::mem::replace(&mut store.recovery.bytes, retained_bytes);
        let runtime = store.generation.as_mut().expect("validated generation");
        self.state = State::Published {
            index: std::mem::replace(&mut store.index, index),
            snapshot: store.snapshot.replace(snapshot),
            old: std::mem::replace(&mut runtime.layout, layout),
            dir: std::mem::take(&mut prepared.dir),
            worker,
        };
        runtime.flight = None;
        store.poisoned = false;
        self.swap_ns = elapsed_ns(start);
    }

    /// Reclaim off-actor. On filesystem cleanup failure recovery may reclaim
    /// verified orphans later; it must never roll back the committed selector.
    pub fn reclaim(self) -> RetirementReport {
        self.reclaim_inner(None)
    }

    /// Shutdown only releases the test rendezvous; it must never skip
    /// reclamation or release the path fence before cleanup completes.
    pub fn reclaim_with_shutdown(self, shutdown: &AtomicBool) -> RetirementReport {
        self.reclaim_inner(Some(shutdown))
    }

    fn reclaim_inner(self, _shutdown: Option<&AtomicBool>) -> RetirementReport {
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        if let Some(shutdown) = _shutdown {
            generation_test_hooks::pause_while("pause_retire", "paused_retire", || {
                Ok(!shutdown.load(Ordering::Acquire))
            })
            .expect("test retirement barrier failed");
        }
        let mut report = RetirementReport::default();
        let destruction = std::time::Instant::now();
        drop(self.dirty);
        let (old, dir, _worker) = match self.state {
            State::Rejected(mut prepared) => {
                // Keep the staged inode pinned through the identity check.
                // Exclude the unlink from the pure destruction interval.
                report.destruction_ns = elapsed_ns(destruction);
                let output = prepared.output.take().expect("unselected output");
                let cleanup = std::time::Instant::now();
                let path = build::staging_path(&prepared.dir, output.checkpoint.id);
                // A failed selector transition may already have renamed
                // the stage. Never issue a redundant barrier in that case.
                report.cleanup_pending = match output.discard_staging(&path) {
                    Ok(true) => sync_directory(&prepared.dir).is_err(),
                    Ok(false) => false,
                    Err(_) => true,
                };
                report.cleanup_ns = elapsed_ns(cleanup);
                let rest = std::time::Instant::now();
                drop(output);
                drop(prepared);
                report.destruction_ns = report.destruction_ns.saturating_add(elapsed_ns(rest));
                return report;
            }
            State::Published {
                index,
                snapshot,
                old,
                dir,
                worker,
            } => {
                drop(index);
                drop(snapshot);
                (old, dir, worker)
            }
        };
        report.destruction_ns = elapsed_ns(destruction);
        step!("generation.before_reclaim");
        #[cfg(all(test, unix))]
        tests::obstruct_cleanup();
        let cleanup = std::time::Instant::now();
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        if generation_test_hooks::fail_if_set("fail_cleanup").is_err() {
            report.cleanup_pending = true;
            report.cleanup_ns = elapsed_ns(cleanup);
            return report;
        }
        let obsolete = old
            .sealed
            .iter()
            .map(|s| wal_path(&dir, s.id))
            .chain(old.checkpoint.map(|old| checkpoint_path(&dir, old.id)));
        for path in obsolete {
            match fs::remove_file(path) {
                Ok(()) => report.reclaimed_files += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(_) => report.cleanup_pending = true,
            }
        }
        if sync_directory(&dir).is_err() {
            report.cleanup_pending = true;
        }
        report.cleanup_ns = elapsed_ns(cleanup);
        step!("generation.after_reclaim");
        report
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{cell::RefCell, thread};
    use tempfile::tempdir;

    thread_local! {
        static OBSTRUCT_AFTER_SELECTOR: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }

    pub(super) fn obstruct_cleanup() {
        if let Some(path) = OBSTRUCT_AFTER_SELECTOR.take() {
            // Runs only in the owning test thread after successful selection.
            // A nonregular path makes the real remove_file fail even as root.
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
        }
    }

    fn fixture(path: &Path) -> io::Result<Store> {
        let mut store = Store::open_with_cache(path, 3)?;
        store.apply(&[(b"base".to_vec(), Some(b"old".to_vec()))])?;
        assert!(!Store::has_checkpoint_generations(path)?);
        store.enable_checkpoint_generations()?;
        assert!(Store::has_checkpoint_generations(path)?);
        store.apply(&[(b"base".to_vec(), Some(b"new".to_vec()))])?;
        Ok(store)
    }

    fn failure(error: io::Error, store: &Store) -> CheckpointFailure {
        CheckpointFailure::classify(&error, store.checkpoint_status().poisoned)
    }

    #[test]
    fn published_retirement_pins_old_files_across_owner_reopen_and_moves_off_actor(
    ) -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let changes = (0_u32..2048)
            .map(|n| (n.to_be_bytes().to_vec(), Some(vec![n as u8; 128])))
            .collect::<Vec<_>>();
        store.apply(&changes)?;
        let budget = CheckpointBudget::default();
        let before = store.checkpoint_status();
        let capture = store.begin_checkpoint_generation(budget)?;
        let old = Manifest::read(root)?.unwrap();
        let old_page = checkpoint_path(root, old.checkpoint.unwrap().id);
        let old_wal = wal_path(root, old.sealed[0].id);
        assert_eq!(before.wal_bytes, store.checkpoint_status().wal_bytes);
        let prepared = capture.build()?;
        store.apply(&[(b"tail".to_vec(), Some(b"kept".to_vec()))])?;
        let at_publish = store.checkpoint_status();
        let (published, retirement) = store.publish_checkpoint_deferred(prepared);
        let published = published?;
        assert!(published.cleanup_pending);
        assert_eq!(published.reclaimed_files, 0);
        assert_eq!(published.checkpoint_sequence, before.sequence);
        assert_eq!(published.durable_sequence, at_publish.sequence);
        assert_eq!(
            published.retained_suffix_bytes,
            at_publish.wal_bytes - before.wal_bytes
        );
        assert_eq!(
            store.checkpoint_status().wal_bytes,
            published.retained_suffix_bytes
        );
        assert_eq!(retirement.bytes(), at_publish.retirement_bytes);
        assert!(retirement.bytes() <= at_publish.reservation_bytes(&budget));
        let State::Published {
            ref index,
            ref snapshot,
            ..
        } = retirement.state
        else {
            panic!("no old runtime")
        };
        assert_eq!(index.len, 2050);
        assert_eq!(index.key_bytes, 2050 * 4);
        assert!(snapshot.is_some());
        assert_eq!(retirement.dirty.len(), 2050);
        assert!(old_page.exists() && old_wal.exists());
        drop(store);

        let mut reopened = Store::open(root)?;
        assert!(old_page.exists() && old_wal.exists());
        assert_eq!(reopened.try_get(b"tail")?, Some(b"kept".to_vec()));
        assert_eq!(reopened.try_get(b"base")?, Some(b"new".to_vec()));
        let blocked = reopened.begin_checkpoint_generation(budget).err().unwrap();
        assert_eq!(failure(blocked, &reopened), CheckpointFailure::Busy);
        // Retirement fences only maintenance. Appends and reads still proceed.
        reopened.apply(&[(b"after".to_vec(), Some(b"alive".to_vec()))])?;
        let report = thread::spawn(move || retirement.reclaim()).join().unwrap();
        assert!(!report.cleanup_pending);
        assert_eq!(report.reclaimed_files, 2);
        assert!(!old_page.exists() && !old_wal.exists());
        assert!(checkpoint_path(root, published.checkpoint_id).exists());
        reopened.checkpoint()?;
        drop(reopened);
        let recovered = Store::open(root)?;
        for (k, v) in changes {
            assert_eq!(recovered.try_get(&k)?, v);
        }
        assert_eq!(recovered.try_get(b"after")?, Some(b"alive".to_vec()));
        Ok(())
    }

    #[test]
    fn refused_publication_retains_partially_replayed_candidate_and_dirty_keys() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let budget = CheckpointBudget {
            max_index_bytes: 264, // exactly one four-byte key at the cut
            max_suffix_bytes: 1 << 20,
            max_suffix_effects: 127,
            ..Default::default()
        };
        let reserved = store.checkpoint_status().reservation_bytes(&budget);
        let capture = store.begin_checkpoint_generation(budget)?;
        let staging = build::staging_path(root, capture.id);
        let prepared = capture.build()?;
        let updates = (0_u32..128)
            .map(|id| (id.to_be_bytes().to_vec(), Some(vec![0xf0; 4096])))
            .collect::<Vec<_>>();
        store.apply(&updates)?;
        let before = Manifest::read(root)?;
        let (published, retirement) = store.publish_checkpoint_deferred(prepared);
        assert_eq!(
            failure(published.unwrap_err(), &store),
            CheckpointFailure::Budget
        );
        assert_eq!(Manifest::read(root)?, before);
        assert_eq!(retirement.runtime_swap_ns(), 0);
        assert!(retirement.bytes() <= reserved);
        assert_eq!(retirement.dirty.len(), 127);
        let State::Rejected(ref ready) = retirement.state else {
            panic!("lost rejected candidate")
        };
        assert_eq!(ready.output.as_ref().unwrap().index.len, 128);
        assert!(staging.exists());
        store.abort_checkpoint_generation()?;
        store.apply(&[(b"later".to_vec(), Some(vec![42]))])?;
        assert!(
            !thread::spawn(move || retirement.reclaim())
                .join()
                .unwrap()
                .cleanup_pending
        );
        assert!(!staging.exists());
        drop(store);
        let recovered = Store::open(root)?;
        for (k, v) in updates {
            assert_eq!(recovered.try_get(&k)?, v);
        }
        assert_eq!(recovered.try_get(b"later")?, Some(vec![42]));
        Ok(())
    }

    #[test]
    fn typed_errors_distinguish_budget_stale_and_cancel_from_damage() -> io::Result<()> {
        let tmp = tempdir()?;
        let mut store = fixture(tmp.path())?;
        let budget = CheckpointBudget::default();
        let capture = store.begin_checkpoint_generation(budget)?;
        store.abort_checkpoint_generation()?;
        let error = capture.build().err().unwrap();
        assert_eq!(failure(error, &store), CheckpointFailure::Cancelled);
        let too_small = CheckpointBudget {
            max_frame_bytes: 1,
            ..budget
        };
        let error = store
            .begin_checkpoint_generation(too_small)?
            .build()
            .err()
            .unwrap();
        assert_eq!(failure(error, &store), CheckpointFailure::Budget);
        let ready = store.begin_checkpoint_generation(budget)?.build()?;
        store.abort_checkpoint_generation()?;
        let next = store.begin_checkpoint_generation(budget)?;
        let (rejected, old) = store.publish_checkpoint_deferred(ready);
        assert_eq!(
            failure(rejected.unwrap_err(), &store),
            CheckpointFailure::Stale
        );
        assert!(old.bytes() <= store.checkpoint_status().reservation_bytes(&budget));
        assert!(!old.reclaim().cleanup_pending);
        let ready = next.build()?;
        store.publish_checkpoint_generation(ready)?;
        // Prose matching would misclassify this untyped corruption.
        assert_eq!(
            failure(invalid("checkpoint index byte budget exceeded"), &store),
            CheckpointFailure::Invariant
        );
        assert_eq!(
            failure(io::Error::from(io::ErrorKind::StorageFull), &store),
            CheckpointFailure::Invariant
        );
        assert_eq!(
            failure(
                checkpoint_error::output(io::Error::from(io::ErrorKind::StorageFull)),
                &store
            ),
            CheckpointFailure::Io
        );
        assert!(CheckpointFailure::Invariant.is_fatal());
        assert!(!CheckpointFailure::Budget.is_fatal());
        assert_eq!(
            store
                .checkpoint_status()
                .reservation_bytes(&CheckpointBudget {
                    max_suffix_bytes: u64::MAX,
                    ..budget
                }),
            u64::MAX
        );
        Ok(())
    }

    #[test]
    fn selector_install_failure_never_authorizes_old_file_retirement() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let ready = store
            .begin_checkpoint_generation(Default::default())?
            .build()?;
        store.apply(&[(b"tail".to_vec(), Some(vec![8]))])?;
        let old = Manifest::read(root)?.unwrap();
        // Force File::create_new of the replacement selector to fail after
        // the immutable page rename. This tests real I/O without test hooks.
        fs::write(root.join(SELECTOR_TEMP), b"already exists")?;
        let (published, rejected) = store.publish_checkpoint_deferred(ready);
        let error = published.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(failure(error, &store), CheckpointFailure::Ambiguous);
        assert!(CheckpointFailure::Ambiguous.is_fatal());
        assert!(store.try_get(b"base").is_err());
        assert!(store.apply(&[(b"base".to_vec(), None)]).is_err());
        let State::Rejected(ref ready) = rejected.state else {
            panic!("unexpected retirement")
        };
        let output = ready.output.as_ref().unwrap();
        assert!(!output.discard_staging(&build::staging_path(root, output.checkpoint.id))?);
        assert_eq!(rejected.reclaim().reclaimed_files, 0);
        assert_eq!(Manifest::read(root)?, Some(old));
        drop(store);
        let recovered = Store::open(root)?;
        assert_eq!(recovered.try_get(b"tail")?, Some(vec![8]));
        assert_eq!(recovered.try_get(b"base")?, Some(b"new".to_vec()));
        Ok(())
    }

    #[test]
    fn synchronous_checkpoint_if_needed_preserves_success_and_latches_failed_cleanup(
    ) -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        for explicit in [false, true] {
            let path = root.join(if explicit { "explicit" } else { "scheduled" });
            let mut store = fixture(&path)?;
            let previous = Manifest::read(&path)?.unwrap();
            let obstruction = checkpoint_path(&path, previous.checkpoint.unwrap().id);
            OBSTRUCT_AFTER_SELECTOR.set(Some(obstruction.clone()));
            store.apply(&[(b"pre".to_vec(), Some(vec![6]))])?;
            if explicit {
                let ready = store
                    .begin_checkpoint_generation(Default::default())?
                    .build()?;
                let result = store.publish_checkpoint_generation(ready)?;
                assert!(result.cleanup_pending);
                assert_eq!(result.durable_sequence, result.checkpoint_sequence);
            } else {
                // Legacy scheduling on a directory that is already using
                // generations used to discard cleanup_pending here.
                assert!(store.checkpoint_if_needed(1)?);
            }
            let status = store.checkpoint_status();
            assert!(status.cleanup_pending);
            assert!(!status.poisoned);
            assert_eq!(status.checkpoint_sequence, status.sequence);
            assert_eq!(status.wal_bytes, 0);
            let selected = Manifest::read(&path)?.unwrap();
            assert_ne!(selected, previous);
            assert_eq!(selected.checkpoint.unwrap().sequence, status.sequence);
            assert!(obstruction.is_dir());

            store.apply(&[(b"post".to_vec(), Some(vec![7]))])?;
            let err = store.checkpoint_if_needed(1).unwrap_err();
            assert_eq!(failure(err, &store), CheckpointFailure::Cleanup);
            assert_eq!(Manifest::read(&path)?, Some(selected.clone()));
            assert_eq!(store.try_get(b"post")?, Some(vec![7]));
            drop(store);

            let mut reopened = Store::open(&path)?;
            assert!(reopened.checkpoint_status().cleanup_pending);
            assert_eq!(reopened.try_get(b"pre")?, Some(vec![6]));
            assert_eq!(reopened.try_get(b"post")?, Some(vec![7]));
            fs::remove_dir(obstruction)?;
            assert!(reopened.checkpoint_status().cleanup_pending);
            assert_eq!(
                failure(reopened.checkpoint().unwrap_err(), &reopened),
                CheckpointFailure::Cleanup
            );
            drop(reopened);
            let mut recovered = Store::open(&path)?;
            assert!(!recovered.checkpoint_status().cleanup_pending);
            assert!(recovered.checkpoint_if_needed(1)?);
            assert_eq!(recovered.try_get(b"post")?, Some(vec![7]));
        }
        Ok(())
    }

    #[test]
    fn synchronous_stale_candidate_with_uncleanable_staging_latches_refusal() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let capture = store.begin_checkpoint_generation(Default::default())?;
        let stage = build::staging_path(root, capture.id);
        let ready = capture.build()?;
        store.abort_checkpoint_generation()?;
        fs::remove_file(&stage)?;
        fs::create_dir(&stage)?;
        let selected = Manifest::read(root)?;
        let error = store.publish_checkpoint_generation(ready).unwrap_err();
        assert_eq!(failure(error, &store), CheckpointFailure::Cleanup);
        assert!(store.checkpoint_status().cleanup_pending);
        assert!(!store.checkpoint_status().poisoned);
        assert_eq!(Manifest::read(root)?, selected);
        assert!(stage.is_dir());
        store.apply(&[(b"post".to_vec(), Some(vec![1]))])?;
        assert_eq!(store.try_get(b"post")?, Some(vec![1]));
        Ok(())
    }

    #[test]
    fn orphan_next_segment_prevents_unbounded_rotation_and_does_not_clobber() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let prior = Manifest::read(root)?.unwrap();
        let occupied = wal_path(root, prior.active.id + 1);
        let beyond = wal_path(root, prior.active.id + 2);
        fs::write(&occupied, b"unselected orphan")?;
        for _ in 0..3 {
            let error = store
                .begin_checkpoint_generation(Default::default())
                .err()
                .unwrap();
            assert_eq!(failure(error, &store), CheckpointFailure::Cleanup);
            assert!(store.checkpoint_status().cleanup_pending);
            assert!(!beyond.exists());
            assert_eq!(fs::read(&occupied)?, b"unselected orphan");
        }
        assert_eq!(Manifest::read(root)?, Some(prior));
        store.apply(&[(b"later".to_vec(), Some(vec![9]))])?;
        drop(store);
        let mut reopened = Store::open(root)?;
        assert!(!occupied.exists()); // verified recovery under the path fence
        reopened.checkpoint()?;
        assert_eq!(reopened.try_get(b"later")?, Some(vec![9]));
        Ok(())
    }

    #[test]
    fn staging_collision_and_unconfirmed_cleanup_are_sticky_not_retryable() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let capture = store.begin_checkpoint_generation(Default::default())?;
        let stage = build::staging_path(root, capture.id);
        let old = File::create_new(&stage)?;
        let error = capture.build().err().unwrap();
        assert_eq!(failure(error, &store), CheckpointFailure::Cleanup);
        assert!(stage.exists());
        fs::rename(&stage, root.join("original"))?;
        fs::write(&stage, b"replacement")?;
        let error = build::discard_created(&old, &stage).unwrap_err();
        assert_eq!(failure(error, &store), CheckpointFailure::Cleanup);
        assert_eq!(fs::read(&stage)?, b"replacement");
        assert_eq!(store.try_get(b"base")?, Some(b"new".to_vec()));
        Ok(())
    }

    #[test]
    fn selected_input_loss_is_fatal_even_when_output_cleanup_succeeds() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = fixture(root)?;
        let capture = store.begin_checkpoint_generation(Default::default())?;
        let stage = build::staging_path(root, capture.id);
        let selected = checkpoint_path(root, capture.layout.checkpoint.unwrap().id);
        fs::remove_file(selected)?;
        let error = capture.build().err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(failure(error, &store), CheckpointFailure::Invariant);
        assert!(!stage.exists());
        Ok(())
    }

    #[test]
    fn recovery_cleanup_failure_is_sticky_but_does_not_block_foreground_writes() -> io::Result<()> {
        let tmp = tempdir()?;
        let root = tmp.path();
        drop(fixture(root)?);
        let orphan = build::staging_path(root, 723);
        fs::create_dir(&orphan)?;
        let prior = Manifest::read(root)?;
        for attempt in 1..=2 {
            let mut store = Store::open(root)?;
            let blocked = store
                .begin_checkpoint_generation(Default::default())
                .err()
                .unwrap();
            assert_eq!(failure(blocked, &store), CheckpointFailure::Cleanup);
            assert!(orphan.is_dir());
            assert_eq!(prior, Manifest::read(root)?);
            store.apply(&[(b"later".to_vec(), Some(vec![attempt]))])?;
            if attempt == 2 {
                fs::remove_dir(&orphan)?;
                let still_blocked = store
                    .begin_checkpoint_generation(Default::default())
                    .err()
                    .unwrap();
                assert_eq!(failure(still_blocked, &store), CheckpointFailure::Cleanup);
            }
        }
        let mut reopened = Store::open(root)?;
        reopened.checkpoint()?;
        assert_eq!(reopened.try_get(b"later")?, Some(vec![2]));
        Ok(())
    }

    #[test]
    fn key_accounting_is_stable_across_updates_tombstones_and_tree_merges() {
        let mut index = Tree::new();
        let mut expected = 0;
        for i in 0_u32..1536 {
            let key = format!("k/{i}").into_bytes();
            expected += key.len();
            index.put(key.clone(), 1);
            index.put(key, 2);
            assert_eq!(index.key_bytes, expected);
        }
        for i in (0_u32..1536).rev() {
            let key = format!("k/{i}").into_bytes();
            expected -= key.len();
            index.delete(&key);
            index.delete(&key);
            assert_eq!(index.key_bytes, expected);
        }
        assert_eq!(index.len, 0);
    }
}
