//! Single-owner generation rotation, recovery, and publication.
use super::generation_builder::{self as build, Prepared};
use super::generation_manifest::{
    checkpoint_path, wal_path, Active, Checkpoint, Manifest, Sealed, MAX_SEALED, SELECTOR_TEMP,
};
use super::*;
use rand::RngCore;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

pub use build::CheckpointBudget;
const WORK_LOCK: &str = "titan.checkpoint.worker.lock";

pub(super) struct Runtime {
    layout: Manifest,
    cleanup_pending: bool,
    flight: Option<Arc<AtomicBool>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if let Some(token) = self.flight.take() {
            token.store(true, Ordering::Release);
        }
    }
}

/// A fixed-sequence capture. Moving it to another thread does not move or
/// lock the Store. Its pinned files cannot be reclaimed while it is building.
pub struct CheckpointCapture {
    dir: PathBuf,
    layout: Manifest,
    id: u64,
    budget: CheckpointBudget,
    cache: usize,
    token: Arc<AtomicBool>,
    _worker: WorkerLock,
}

pub struct PreparedCheckpoint {
    cache_limit: usize,
    dir: PathBuf,
    layout: Manifest,
    budget: CheckpointBudget,
    token: Arc<AtomicBool>,
    output: Option<Prepared>,
}

impl Drop for PreparedCheckpoint {
    fn drop(&mut self) {
        if let Some(output) = self.output.as_ref() {
            let _ = output.discard_staging(&build::staging_path(&self.dir, output.checkpoint.id));
        }
    }
}

impl CheckpointCapture {
    /// Physical Store sequence, independent of SQL transaction or Raft indices.
    pub fn sequence(&self) -> u64 {
        // Validated selector always starts at a positive sequence.
        self.layout.active.first - 1
    }

    pub fn build(self) -> io::Result<PreparedCheckpoint> {
        let output = build::build(
            &self.dir,
            &self.layout,
            self.id,
            &self.budget,
            self.cache,
            &self.token,
        )?;
        Ok(PreparedCheckpoint {
            cache_limit: self.cache,
            dir: self.dir.clone(),
            layout: self.layout.clone(),
            budget: self.budget,
            token: self.token.clone(),
            output: Some(output),
        })
    }
}

#[derive(Clone, Debug)]
pub struct CheckpointResult {
    pub checkpoint_id: u64,
    pub checkpoint_sequence: u64,
    pub durable_sequence: u64,
    pub retained_suffix_bytes: u64,
    pub retained_suffix_frames: u64,
    pub reclaimed_files: usize,
    pub cleanup_pending: bool,
}

macro_rules! step {
    ($name:literal) => {
        #[cfg(test)]
        phase5_failpoints::at($name);
    };
}

mod retirement;
pub use retirement::{CheckpointRetirement, CheckpointStatus, RetirementReport};

fn next(n: u64) -> io::Result<u64> {
    n.checked_add(1)
        .ok_or_else(|| invalid("generation identifier or sequence exhausted"))
}

fn busy(message: &'static str) -> io::Error {
    CheckpointFailure::Busy.error(io::ErrorKind::WouldBlock, message)
}

struct WorkerLock(File);
impl Drop for WorkerLock {
    fn drop(&mut self) {
        // Explicit unlock also covers a concurrent fork's briefly inherited
        // descriptor, as in the main Store ownership fence.
        let _ = self.0.unlock();
    }
}

fn try_worker(dir: &Path) -> io::Result<WorkerLock> {
    let path = dir.join(WORK_LOCK);
    if fs::symlink_metadata(&path).is_ok_and(|m| !m.is_file()) {
        return Err(invalid("invalid checkpoint worker lock"));
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.try_lock().map_err(|error| {
        let error = io::Error::from(error);
        if error.kind() == io::ErrorKind::WouldBlock {
            busy("another checkpoint worker owns the path fence")
        } else {
            error
        }
    })?;
    Ok(WorkerLock(file))
}

fn is_generation_name(value: &str, prefix: &str, suffix: &str) -> bool {
    value
        .strip_prefix(prefix)
        .and_then(|s| s.strip_suffix(suffix))
        .is_some_and(|s| {
            s.len() == 16
                && s.bytes()
                    .all(|n| n.is_ascii_digit() || (b'a'..=b'f').contains(&n))
        })
}

// Only called following a verified recovery and a directory barrier, off the
// publication path. Never remove an input still pinned by a previous owner.
fn clean_orphans(dir: &Path, layout: &Manifest) -> io::Result<()> {
    #[cfg(feature = "velocity-checkpoint-test-hooks")]
    generation_test_hooks::fail_if_set("fail_recovery_cleanup")?;
    let mut keep = HashSet::new();
    if let Some(c) = layout.checkpoint {
        keep.insert(checkpoint_path(dir, c.id));
    }
    for seal in &layout.sealed {
        keep.insert(wal_path(dir, seal.id));
    }
    keep.insert(wal_path(dir, layout.active.id));
    for e in fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let name = name.to_string_lossy();
        if !keep.contains(&e.path())
            && (is_generation_name(&name, "checkpoint-", ".pages")
                || is_generation_name(&name, "checkpoint-", ".staging")
                || is_generation_name(&name, "wal-", ".seg")
                || matches!(name.as_ref(), SELECTOR_TEMP | WAL))
        {
            // Never recurse or follow a foreign object in a reserved slot.
            if !e.file_type()?.is_file() {
                return Err(invalid("nonregular checkpoint orphan blocks maintenance"));
            }
            fs::remove_file(e.path())?;
        }
    }
    sync_directory(dir)
}

impl Store {
    pub(super) fn open_generation(
        dir: PathBuf,
        cache_limit: usize,
        mut fence: wal::Fence,
        layout: Manifest,
    ) -> io::Result<Self> {
        if !cfg!(unix) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "checkpoint generations require Unix directory durability",
            ));
        }
        if fence.empty()? {
            return Err(invalid("missing sequence metadata for generation store"));
        }
        let (snapshot, mut index, base) = if let Some(c) = layout.checkpoint {
            let path = checkpoint_path(&dir, c.id);
            if build::file_sha256(&path)? != c.sha256 {
                return Err(invalid("selected checkpoint digest mismatch"));
            }
            let (snapshot, index) = Snapshot::open(&path, cache_limit)?;
            if snapshot.seq != c.sequence {
                return Err(invalid("selected checkpoint sequence mismatch"));
            }
            (Some(snapshot), index, c.sequence)
        } else {
            (None, Tree::new(), 0)
        };
        let mut dirty = HashSet::new();
        let mut recovery = wal::Recovery {
            sequence: base,
            batches: 0,
            torn: 0,
            bytes: 0,
        };
        for s in &layout.sealed {
            let scan = wal::scan_segment(
                &wal_path(&dir, s.id),
                layout.store_id,
                s.id,
                s.first,
                Some((s.last, s.length)),
                MAX_FRAME,
                |_, data| wal::decode(data, &mut index, &mut dirty),
            )?;
            recovery.batches += scan.batches;
            recovery.bytes += scan.bytes - wal::SEGMENT_HEADER;
        }
        let a = layout.active;
        let active = wal_path(&dir, a.id);
        let scan = wal::scan_segment(
            &active,
            layout.store_id,
            a.id,
            a.first,
            None,
            MAX_FRAME,
            |_, data| wal::decode(data, &mut index, &mut dirty),
        )?;
        if scan.sequence < fence.sequence {
            return Err(invalid(
                "generation present but acknowledged WAL suffix is missing",
            ));
        }
        step!("generation.recover_verified");
        // A process might have died after selector rename, before directory sync.
        // Establish the selected namespace before any evidence is trimmed or removed.
        sync_directory(&dir)?;
        let mut log = wal::open_segment(&active, layout.store_id, a.id, a.first)?;
        if scan.torn != 0 {
            log.set_len(scan.bytes)?;
            log.sync_all()?;
        }
        log.seek(SeekFrom::Start(scan.bytes))?;
        if scan.sequence > fence.sequence {
            fence.advance(scan.sequence)?;
        }
        recovery.sequence = scan.sequence;
        recovery.batches += scan.batches;
        recovery.bytes += scan.bytes - wal::SEGMENT_HEADER;
        recovery.torn = scan.torn;
        // A previous owner may still be retiring its pinned files. That
        // lock is transient: begin_checkpoint_generation checks it again.
        // Native node.lock spans shutdown and worker join; a standalone
        // takeover while Busy does not itself rescan after the lock clears.
        // An actual cleanup failure, however, must not be reset by reopening
        // and allocating fresh staging files while old orphans accumulate.
        let cleanup_pending = match try_worker(&dir) {
            Ok(_lock) => clean_orphans(&dir, &layout).is_err(),
            Err(error) => CheckpointFailure::classify(&error, false) != CheckpointFailure::Busy,
        };
        Ok(Self {
            dir,
            index,
            dirty,
            snapshot,
            cache_limit,
            log,
            recovery,
            poisoned: false,
            last_write: None,
            group: None,
            generation: Some(Runtime {
                layout,
                cleanup_pending,
                flight: None,
            }),
            fence,
        })
    }

    /// Explicit one-way conversion under the Store's exclusive lock. Requires
    /// a stopped serving process and a verified legacy backup. A crash before
    /// the first selector is durable can require offline operator recovery.
    pub fn enable_checkpoint_generations(&mut self) -> io::Result<()> {
        self.healthy()?;
        if self.generation.is_some() {
            return Ok(());
        }
        if !cfg!(unix) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "checkpoint generations require Unix directory durability",
            ));
        }
        let _lock = try_worker(&self.dir)?;
        self.checkpoint()?;
        let sequence = self.recovery.sequence;
        let mut store_id = [0; 16];
        rand::rngs::OsRng
            .try_fill_bytes(&mut store_id)
            .map_err(|e| io::Error::other(e.to_string()))?;
        if store_id == [0; 16] {
            return Err(invalid("empty store identity"));
        }
        let old = self.dir.join(SNAPSHOT);
        let checkpoint = Checkpoint {
            id: 1,
            sequence,
            length: old.metadata()?.len(),
            sha256: build::file_sha256(&old)?,
        };
        let active = Active {
            id: 1,
            first: next(sequence)?,
        };
        let layout = Manifest {
            store_id,
            epoch: 1,
            checkpoint: Some(checkpoint),
            sealed: Vec::new(),
            active,
        };
        self.poisoned = true;
        fs::hard_link(&old, checkpoint_path(&self.dir, checkpoint.id))?;
        let log = wal::create_segment(
            &wal_path(&self.dir, active.id),
            store_id,
            active.id,
            active.first,
        )?;
        layout.publish(&self.dir)?;
        self.log = log;
        // Authoritative after the selector barrier. Trouble deleting the
        // legacy WAL suspends further maintenance, not foreground serving.
        let cleanup_pending = match fs::remove_file(self.dir.join(WAL)) {
            Ok(()) => sync_directory(&self.dir).is_err(),
            Err(error) => error.kind() != io::ErrorKind::NotFound,
        };
        self.generation = Some(Runtime {
            layout,
            cleanup_pending,
            flight: None,
        });
        self.poisoned = false;
        Ok(())
    }

    /// Rotate the current active WAL at the acknowledged local sequence.
    /// At the sealed-segment limit, retry the previous admitted cut instead
    /// of dropping writes or growing the selector; inspect Capture::sequence().
    pub fn begin_checkpoint_generation(
        &mut self,
        budget: CheckpointBudget,
    ) -> io::Result<CheckpointCapture> {
        let result = self.capture_checkpoint_generation(budget);
        self.note_checkpoint_failure(result.as_ref().err());
        result
    }

    fn capture_checkpoint_generation(
        &mut self,
        budget: CheckpointBudget,
    ) -> io::Result<CheckpointCapture> {
        self.healthy()?;
        self.maintenance_cleanup_verified()?;
        let Some(runtime) = &mut self.generation else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "checkpoint generation layout is not enabled",
            ));
        };
        if let Some(token) = runtime.flight.as_ref() {
            if Arc::strong_count(token) > 1 {
                return Err(busy("a checkpoint is already in flight"));
            }
            runtime.flight = None;
        }
        let worker = try_worker(&self.dir)?;
        let sequence = self.recovery.sequence;
        if self.fence.sequence != sequence {
            return Err(invalid(
                "checkpoint capture is not at acknowledged sequence",
            ));
        }
        let mut layout = runtime.layout.clone();
        let active_size = self.log.metadata()?.len();
        if layout.active.first <= sequence && layout.sealed.len() < MAX_SEALED {
            if active_size <= wal::SEGMENT_HEADER {
                return Err(invalid("current WAL is missing acknowledged frames"));
            }
            let a = layout.active;
            layout.sealed.push(Sealed {
                id: a.id,
                first: a.first,
                last: sequence,
                length: active_size,
            });
            // Exactly one create_new attempt. A leftover next WAL needs
            // verified cleanup, not unbounded actor-side orphan scanning.
            let id = next(a.id)?;
            layout.epoch = next(layout.epoch)?;
            layout.active = Active {
                id,
                first: next(sequence)?,
            };
            layout.validate()?;
            let active = layout.active;
            let file =
                wal::create_segment(&wal_path(&self.dir, id), layout.store_id, id, active.first)?;
            self.poisoned = true;
            step!("generation.rotate_before_selector");
            layout.publish(&self.dir)?;
            step!("generation.rotate_after_selector");
            self.log = file;
            runtime.layout = layout.clone();
            self.poisoned = false;
        } else if layout.active.first <= sequence {
            // At the segment cap rebuild at the last already-sealed cut.
            // Appends remain available; publication still enforces the suffix
            // budget rather than silently dropping work or growing the selector.
            if active_size <= wal::SEGMENT_HEADER {
                return Err(invalid("current WAL is missing acknowledged frames"));
            }
        } else if layout.active.first != next(sequence)? || active_size != wal::SEGMENT_HEADER {
            return Err(invalid("active WAL lies outside acknowledged frontier"));
        }
        let id = (0..32)
            .find_map(|_| {
                let random = rand::rngs::OsRng.next_u64();
                (random != 0
                    && fs::symlink_metadata(checkpoint_path(&self.dir, random))
                        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
                    && fs::symlink_metadata(build::staging_path(&self.dir, random))
                        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound))
                .then_some(random)
            })
            .ok_or_else(|| invalid("could not allocate a fresh checkpoint identifier"))?;
        let token = Arc::new(AtomicBool::new(false));
        runtime.flight = Some(token.clone());
        Ok(CheckpointCapture {
            dir: self.dir.clone(),
            layout,
            id,
            budget,
            cache: self.cache_limit,
            token,
            _worker: worker,
        })
    }

    /// Cancel the current capture without dropping any durable foreground write.
    pub fn abort_checkpoint_generation(&mut self) -> io::Result<()> {
        self.healthy()?;
        if let Some(token) = self.generation.as_mut().and_then(|r| r.flight.take()) {
            token.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Only checkpoint maintenance is blocked. The selected generation and
    /// its committed foreground suffix remain authoritative. There is no
    /// in-place reset: reopening must independently verify and clean orphans.
    pub fn note_checkpoint_cleanup_pending(&mut self) {
        if let Some(runtime) = &mut self.generation {
            runtime.cleanup_pending = true;
        }
    }

    pub(super) fn note_checkpoint_failure(&mut self, error: Option<&io::Error>) {
        if error.is_some_and(|e| {
            CheckpointFailure::classify(e, self.poisoned) == CheckpointFailure::Cleanup
        }) {
            self.note_checkpoint_cleanup_pending();
        }
    }

    fn maintenance_cleanup_verified(&self) -> io::Result<()> {
        if self.checkpoint_cleanup_pending() {
            Err(CheckpointFailure::Cleanup.error(
                io::ErrorKind::Other,
                "generation cleanup incomplete; repair reserved paths and reopen",
            ))
        } else {
            Ok(())
        }
    }

    pub(super) fn checkpoint_cleanup_pending(&self) -> bool {
        self.generation
            .as_ref()
            .is_some_and(|runtime| runtime.cleanup_pending)
    }

    /// Select the worker's immutable pages and retain all writes after its cut.
    pub fn publish_checkpoint_generation(
        &mut self,
        prepared: PreparedCheckpoint,
    ) -> io::Result<CheckpointResult> {
        let (result, retirement) = self.publish_checkpoint_deferred(prepared);
        let report = retirement.reclaim();
        if report.cleanup_pending {
            self.note_checkpoint_cleanup_pending();
            // The durable selection must not be reported as failed, and
            // an ambiguous selector failure keeps its original fatal error.
            // On a safe failed attempt, surface the stronger cleanup refusal.
            if let Err(error) = &result {
                if !CheckpointFailure::classify(error, self.poisoned).is_fatal() {
                    return Err(CheckpointFailure::Cleanup.error(
                        io::ErrorKind::Other,
                        "checkpoint candidate cleanup unverified; reopen the store",
                    ));
                }
            }
        }
        self.note_checkpoint_failure(result.as_ref().err());
        result.map(|mut published| {
            published.reclaimed_files = report.reclaimed_files;
            published.cleanup_pending = report.cleanup_pending;
            published
        })
    }

    /// The caller must retire the returned ownership even on errors. No
    /// reclamation can begin until this consuming API returns. A successful
    /// result reports cleanup pending until the worker reports completion.
    pub fn publish_checkpoint_deferred(
        &mut self,
        prepared: PreparedCheckpoint,
    ) -> (io::Result<CheckpointResult>, CheckpointRetirement) {
        let mut retirement = prepared.into_retirement();
        let result = self.select_checkpoint(&mut retirement);
        (result, retirement)
    }

    fn select_checkpoint(
        &mut self,
        retirement: &mut CheckpointRetirement,
    ) -> io::Result<CheckpointResult> {
        let (prepared, dirty, suffix_bytes) = retirement.publication_parts();
        self.healthy()?;
        self.maintenance_cleanup_verified()?;
        let runtime = self
            .generation
            .as_mut()
            .ok_or_else(|| invalid("checkpoint generation layout is not enabled"))?;
        if runtime.layout != prepared.layout
            || prepared.dir != self.dir
            || !runtime
                .flight
                .as_ref()
                .is_some_and(|t| Arc::ptr_eq(t, &prepared.token))
            || prepared.token.load(Ordering::Acquire)
        {
            return Err(CheckpointFailure::Stale.error(
                io::ErrorKind::InvalidData,
                "stale or foreign checkpoint capture",
            ));
        }
        let worker = try_worker(&self.dir)?;
        let budget = prepared.budget;
        let c = prepared
            .output
            .as_ref()
            .ok_or_else(|| invalid("missing prepared checkpoint"))?
            .checkpoint;
        let old = &runtime.layout;
        let a = old.active;
        let tail = self.recovery.sequence;
        if next(c.sequence)? != a.first || self.fence.sequence != tail {
            return Err(invalid(
                "checkpoint cut does not match acknowledged frontier",
            ));
        }
        let active_path = wal_path(&self.dir, a.id);
        let bytes = self.log.metadata()?.len();
        if bytes < wal::SEGMENT_HEADER {
            return Err(invalid("active WAL missing segment header"));
        }
        let refused = |message| CheckpointFailure::Budget.error(io::ErrorKind::WouldBlock, message);
        if bytes > budget.max_suffix_bytes {
            return Err(refused("checkpoint publication suffix byte limit exceeded"));
        }
        *suffix_bytes = bytes - wal::SEGMENT_HEADER;
        let mut frames = 0u64;
        let mut effects = 0usize;
        let candidate = prepared.output.as_mut().unwrap();
        let recovery = wal::scan_segment(
            &active_path,
            old.store_id,
            a.id,
            a.first,
            None,
            budget.max_frame_bytes,
            |_, data| {
                frames += 1;
                if frames > budget.max_suffix_frames {
                    return Err(refused(
                        "checkpoint publication suffix frame limit exceeded",
                    ));
                }
                wal::visit_batch(data, |key, value| {
                    effects += 1;
                    if effects > budget.max_suffix_effects {
                        return Err(refused(
                            "checkpoint publication suffix operation limit exceeded",
                        ));
                    }
                    if value.is_some_and(|v| v.len() > budget.max_value_bytes) {
                        return Err(refused(
                            "checkpoint publication suffix value limit exceeded",
                        ));
                    }
                    wal::mutate(&mut candidate.index, dirty, key, value);
                    Ok(())
                })
            },
        )?;
        if recovery.torn != 0 || recovery.bytes != bytes || recovery.sequence != tail {
            return Err(invalid("unverified active suffix during publication"));
        }

        let layout = Manifest {
            store_id: old.store_id,
            epoch: next(old.epoch)?,
            checkpoint: Some(c),
            sealed: Vec::new(),
            active: a,
        };
        layout.validate()?;
        let staging = build::staging_path(&self.dir, c.id);
        let final_path = checkpoint_path(&self.dir, c.id);
        candidate.verify_staging(&staging)?;
        // No unlink of old data is allowed before the new selector's barrier.
        self.poisoned = true;
        fs::rename(staging, final_path)?;
        step!("generation.before_selector");
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        generation_test_hooks::fail_if_set("fail_publish")?;
        layout.publish_checkpoint(&self.dir)?;
        step!("generation.after_selector");
        retirement.swap(self, layout, worker, bytes - wal::SEGMENT_HEADER);
        Ok(CheckpointResult {
            checkpoint_id: c.id,
            checkpoint_sequence: c.sequence,
            durable_sequence: tail,
            retained_suffix_bytes: bytes - wal::SEGMENT_HEADER,
            retained_suffix_frames: frames,
            reclaimed_files: 0,
            cleanup_pending: true,
        })
    }
}
