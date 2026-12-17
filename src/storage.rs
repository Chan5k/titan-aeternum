//! TITAN durable byte store. The mutable B+ index points at immutable
//! slotted pages or WAL-backed dirty records. A checkpoint compacts to a new
//! generation and reclaims the old pages in one atomic namespace switch.
//! Writers have exclusive &mut access; immutable page readers can share &Store.
pub(crate) mod images;
mod index;
mod pages;
#[cfg(test)]
mod phase5_failpoints;
mod wal;
mod group;

mod generation_manifest;
mod generation_builder;
mod generation_runtime;
mod checkpoint_error;
#[cfg(feature = "velocity-checkpoint-test-hooks")]
mod generation_test_hooks;
pub use checkpoint_error::CheckpointFailure;
pub use generation_runtime::{
    CheckpointBudget, CheckpointCapture, CheckpointResult, CheckpointRetirement, CheckpointStatus,
    PreparedCheckpoint, RetirementReport,
};

use index::Tree;
use pages::{Location, Snapshot, KEY_LIMIT};
use serde::Serialize;
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const VERSION: u16 = 1;
const MAX_FRAME: usize = 1 << 30;
const DEFAULT_CACHE: usize = 256;
const SNAPSHOT: &str = "titan.pages";
const TEMP: &str = "titan.pages.next";
const WAL: &str = "titan.wal";
const FENCE: &str = "titan.meta";
pub(crate) const TYPED_LAB_MARKER: &str = ".titan-offline-typed-lab-v1";
const STANDALONE_FK_MARKER: &str = ".titan-offline-fk-lab-v1";
#[cfg(all(feature = "convergence-typed-sql-lab", not(feature = "convergence-uuid-composite-fk-lab")))]
pub(crate) const TYPED_LAB_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-LAB-V1";
#[cfg(all(feature = "convergence-uuid-composite-fk-lab", not(feature = "convergence-uuid-composite-cascade-lab")))]
pub(crate) const TYPED_LAB_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-UUID-PAIR-V1";
#[cfg(feature = "convergence-uuid-composite-cascade-lab")]
pub(crate) const TYPED_LAB_MAGIC: &[u8] = b"TITAN-TYPED-OFFLINE-UUID-PAIR-CASCADE-V1";

fn refuse_marker(dir: &Path, marker: &str) -> io::Result<()> {
    match fs::symlink_metadata(dir.join(marker)) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
        Ok(_) => Err(invalid("refusing a marked offline typed SQL lab directory")),
    }
}

/// Do not create a lock, log, or data file in a marked experiment directory.
#[cfg(not(feature = "convergence-typed-sql-lab"))]
pub fn reject_offline_typed_lab_dir(dir: &Path) -> io::Result<()> {
    refuse_marker(dir, TYPED_LAB_MARKER)?;
    refuse_marker(dir, STANDALONE_FK_MARKER)
}

#[cfg(feature = "convergence-typed-sql-lab")]
fn require_offline_typed_lab_dir(dir: &Path) -> io::Result<()> {
    refuse_marker(dir, STANDALONE_FK_MARKER)?;
    let marker = dir.join(TYPED_LAB_MARKER);
    let meta = fs::symlink_metadata(&marker)
        .map_err(|_| invalid("use a dedicated TITAN offline typed SQL lab directory"))?;
    if !meta.file_type().is_file() || meta.len() != TYPED_LAB_MAGIC.len() as u64
        || fs::read(marker)? != TYPED_LAB_MAGIC
    {
        return Err(invalid("invalid TITAN offline typed SQL lab marker"));
    }
    Ok(())
}

pub type BatchOp = (Vec<u8>, Option<Vec<u8>>);
pub type Record = (Vec<u8>, Vec<u8>);

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn u16_at(bytes: &[u8], i: usize) -> u16 {
    u16::from_le_bytes(
        bytes[i..i + 2]
            .try_into()
            .expect("bounds checked by frame decoder"),
    )
}
fn u32_at(bytes: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(
        bytes[i..i + 4]
            .try_into()
            .expect("bounds checked by frame decoder"),
    )
}
fn u64_at(bytes: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(
        bytes[i..i + 8]
            .try_into()
            .expect("bounds checked by frame decoder"),
    )
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    // Windows std does not expose a portable directory flush. Snapshot data
    // and WAL data are flushed independently on every supported platform.
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

enum Entry {
    Clean(Location),
    Dirty(Vec<u8>),
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StorageStats {
    pub sequence: u64,
    pub checkpoint_sequence: u64,
    pub keys: usize,
    pub wal_bytes: u64,
    pub dirty_records: usize,
    pub pages: u64,
    pub cache_pages: usize,
    pub cache_limit: usize,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub splits: u64,
    pub merges: u64,
    pub recovered_batches: u64,
    pub torn_bytes: u64,
    pub last_local_write: Option<WriteProfile>,
}

/// Wall-clock spans on this node only; there is no value on cold open.
#[derive(Clone, Debug, Serialize)]
pub struct WriteProfile {
    sequence: u64,
    wal_encode_us: u64,
    wal_append_and_sync_us: u64,
    fence_write_and_sync_us: u64,
    index_publish_us: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct IndexNode {
    pub id: usize,
    pub level: usize,
    pub leaf: bool,
    pub children: Vec<usize>,
    pub used: usize,
    pub capacity: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct PageInfo {
    pub id: u64,
    pub slots: usize,
    pub used: usize,
    pub capacity: usize,
    pub free: usize,
    pub fragmented: usize,
}

pub struct Store {
    dir: PathBuf,
    index: Tree<Entry>,
    dirty: HashSet<Vec<u8>>,
    snapshot: Option<Snapshot>,
    cache_limit: usize,
    log: File,
    recovery: wal::Recovery,
    poisoned: bool,
    last_write: Option<WriteProfile>,
    group: Option<group::Frame>,
    generation: Option<generation_runtime::Runtime>,
    // Last field: keep the file lock until the other handles are dropped.
    fence: wal::Fence,
}

impl Store {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_cache(dir, DEFAULT_CACHE)
    }

    pub fn open_with_cache(dir: impl AsRef<Path>, cache_limit: usize) -> io::Result<Self> {
        #[cfg(not(feature = "convergence-typed-sql-lab"))]
        reject_offline_typed_lab_dir(dir.as_ref())?;
        #[cfg(feature = "convergence-typed-sql-lab")]
        require_offline_typed_lab_dir(dir.as_ref())?;
        if cache_limit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache requires at least one frame",
            ));
        }
        fs::create_dir_all(&dir)?;
        let dir = dir.as_ref().canonicalize()?;
        let mut fence = wal::Fence::open(&dir.join(FENCE))?;
        #[cfg(test)]
        phase5_failpoints::at("open.locked");
        if let Some(manifest) = generation_manifest::Manifest::read(&dir)? {
            return Self::open_generation(dir, cache_limit, fence, manifest);
        }
        let path = dir.join(SNAPSHOT);
        let wal_path = dir.join(WAL);
        if fence.empty()? {
            if path.try_exists()? || wal_path.try_exists()? {
                return Err(invalid("missing sequence metadata for an existing store"));
            }
            fence.advance(0)?;
        }
        let (snapshot, mut index, base) = if path.try_exists()? {
            let (snapshot, index) = Snapshot::open(&path, cache_limit)?;
            let seq = snapshot.seq;
            (Some(snapshot), index, seq)
        } else {
            (None, Tree::new(), 0)
        };
        #[cfg(test)]
        phase5_failpoints::at("open.snapshot_loaded");
        let mut log = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(wal_path)?;
        sync_directory(&dir)?;
        let mut dirty = HashSet::new();
        let recovery = wal::recover(&mut log, &mut fence, base, &mut index, &mut dirty)?;
        #[cfg(test)]
        phase5_failpoints::at("open.recovered");
        // A leftover staging file was never published. The previous snapshot
        // plus the verified WAL remain authoritative.
        let temp = dir.join(TEMP);
        if temp.try_exists()? {
            fs::remove_file(temp)?;
            #[cfg(test)]
            phase5_failpoints::at("open.staging_removed");
        }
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
            generation: None,
            fence,
        })
    }

    fn healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(io::Error::other(
                "uncertain disk write; reopen the store for recovery",
            ))
        } else {
            Ok(())
        }
    }

    fn value(&self, key: &[u8], entry: &Entry) -> io::Result<Vec<u8>> {
        match entry {
            Entry::Dirty(bytes) => Ok(bytes.clone()),
            Entry::Clean(location) => self
                .snapshot
                .as_ref()
                .ok_or_else(|| invalid("missing snapshot"))?
                .read(key, *location),
        }
    }

    /// Fallible read for service code: I/O errors must never look like misses.
    pub fn try_get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.healthy()?;
        if let Some(value) = self.group.as_ref().and_then(|frame| frame.lookup(key)) {
            return Ok(value.clone());
        }
        self.index
            .get(key)
            .map(|entry| self.value(key, entry))
            .transpose()
    }

    /// Convenience for callers that cannot recover from a storage fault.
    /// Use try_get where the error can be handled directly.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.try_get(key).expect("TITAN storage fault during get")
    }

    fn scan(&self, start: &[u8], end: Option<&[u8]>) -> io::Result<Vec<Record>> {
        self.healthy()?;
        if self.group.is_some() {
            return Err(invalid("unmerged range scan during guarded staging"));
        }
        let mut records = Vec::new();
        self.index.visit(start, end, |k, v| -> io::Result<()> {
            records.push((k.to_vec(), self.value(k, v)?));
            Ok(())
        })?;
        Ok(records)
    }

    /// Half-open binary range [start, end).
    pub fn range(&self, start: &[u8], end: &[u8]) -> io::Result<Vec<Record>> {
        self.scan(start, Some(end))
    }

    fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
        let mut end = prefix.to_vec();
        while end.last() == Some(&u8::MAX) {
            end.pop();
        }
        *end.last_mut()? += 1;
        Some(end)
    }

    pub fn prefix(&self, prefix: &[u8]) -> io::Result<Vec<Record>> {
        self.scan(prefix, Self::prefix_end(prefix).as_deref())
    }

    /// Enumerate a bounded set of physical keys without loading values
    /// (including overflow chains) just to stage their deletion.
    pub(crate) fn prefix_keys(&self, prefix: &[u8], limit: usize) -> io::Result<Vec<Vec<u8>>> {
        self.healthy()?;
        if let Some(frame) = &self.group {
            return frame.prefix_keys(self, prefix, limit);
        }
        let mut keys = Vec::new();
        self.index.visit(prefix, Self::prefix_end(prefix).as_deref(), |key, _| {
            if keys.len() >= limit {
                return Err(invalid("key inventory exceeds limit"));
            }
            keys.push(key.to_vec());
            Ok(())
        })?;
        Ok(keys)
    }

    /// Atomically persist an ordered batch. Deletes use None; Some(empty) is
    /// distinct. No visible in-memory mutations precede both durability fences.
    pub fn apply(&mut self, ops: &[BatchOp]) -> io::Result<()> {
        self.healthy()?;
        if ops.is_empty() {
            return Ok(());
        }
        let start = std::time::Instant::now();
        let data = wal::serialize(ops)?;
        let seq = self
            .recovery
            .sequence
            .checked_add(1)
            .ok_or_else(|| invalid("sequence exhausted"))?;
        self.poisoned = true;
        let encoded = std::time::Instant::now();
        let added = wal::append(&mut self.log, seq, &data)?;
        let appended = std::time::Instant::now();
        self.fence.advance(seq)?;
        let fenced = std::time::Instant::now();
        #[cfg(test)]
        phase5_failpoints::at("index.before_publish");
        self.recovery.sequence = seq;
        self.recovery.bytes += added;
        for (k, v) in ops {
            wal::mutate(&mut self.index, &mut self.dirty, k, v.as_deref());
            #[cfg(test)]
            phase5_failpoints::at("index.mutated");
        }
        #[cfg(test)]
        phase5_failpoints::at("index.published");
        // A disposable native harness may stop at this *physical* generation
        // WAL sequence, including on the ordinary startup replay path.
        #[cfg(all(feature = "velocity-checkpoint-test-hooks", feature = "velocity-group-test-hooks"))]
        if self.generation.is_some() {
            generation_test_hooks::pause(
                &format!("frame-{seq}.hold"),
                &format!("frame-{seq}.ready"),
                || Ok(()),
            )?;
        }
        self.last_write = Some(WriteProfile {
            sequence: seq,
            wal_encode_us: encoded.duration_since(start).as_micros() as u64,
            wal_append_and_sync_us: appended.duration_since(encoded).as_micros() as u64,
            fence_write_and_sync_us: fenced.duration_since(appended).as_micros() as u64,
            index_publish_us: fenced.elapsed().as_micros() as u64,
        });
        self.poisoned = false;
        Ok(())
    }

    /// A maintenance loop may call this while holding the writer lock.
    pub fn checkpoint_if_needed(&mut self, max_wal: u64) -> io::Result<bool> {
        self.healthy()?;
        if self.recovery.bytes == 0 || self.recovery.bytes < max_wal {
            return Ok(false);
        }
        self.checkpoint()?;
        Ok(true)
    }

    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.healthy()?;
        if self.generation.is_some() {
            if self.recovery.bytes == 0 {
                return Ok(());
            }
            let capture = self.begin_checkpoint_generation(CheckpointBudget::default())?;
            let result = capture.build()
                .and_then(|prepared| self.publish_checkpoint_generation(prepared))
                .map(|_| ());
            self.note_checkpoint_failure(result.as_ref().err());
            if result.is_err() && !self.poisoned {
                self.abort_checkpoint_generation()?;
            }
            return result;
        }
        let path = self.dir.join(TEMP);
        if path.try_exists()? {
            fs::remove_file(&path)?;
        }
        let mut builder = pages::Builder::create(&path, self.recovery.sequence)?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.staging_created");
        self.index.visit(b"", None, |key, entry| match entry {
            Entry::Dirty(bytes) => builder.push(key, bytes),
            Entry::Clean(_) => builder.push(key, &self.value(key, entry)?),
        })?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.before_finish");
        builder.finish()?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.file_synced");
        let (snapshot, mut index) = Snapshot::open(&path, self.cache_limit)?;
        if snapshot.seq != self.recovery.sequence || index.len != self.index.len {
            return Err(invalid("checkpoint verification failed"));
        }
        index.splits = self.index.splits;
        index.merges = self.index.merges;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.before_publish");
        fs::rename(&path, self.dir.join(SNAPSHOT))?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.published");
        self.poisoned = true;
        sync_directory(&self.dir)?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.directory_barrier");
        self.snapshot = Some(snapshot);
        self.index = index;
        self.dirty.clear();
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.before_truncate");
        self.log.set_len(0)?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.truncated");
        self.log.seek(SeekFrom::Start(0))?;
        self.log.sync_all()?;
        #[cfg(test)]
        phase5_failpoints::at("checkpoint.wal_synced");
        self.recovery.bytes = 0;
        self.poisoned = false;
        Ok(())
    }

    pub fn stats(&self) -> StorageStats {
        let (cache_pages, cache_hits, cache_misses) = self
            .snapshot
            .as_ref()
            .map(Snapshot::stats)
            .unwrap_or_default();
        StorageStats {
            sequence: self.recovery.sequence,
            checkpoint_sequence: self.snapshot.as_ref().map_or(0, |s| s.seq),
            keys: self.index.len,
            wal_bytes: self.recovery.bytes,
            dirty_records: self.dirty.len(),
            pages: self.snapshot.as_ref().map_or(0, |s| s.pages),
            cache_pages,
            cache_hits,
            cache_misses,
            cache_limit: self.cache_limit,
            splits: self.index.splits,
            merges: self.index.merges,
            recovered_batches: self.recovery.batches,
            torn_bytes: self.recovery.torn,
            last_local_write: self.last_write.clone(),
        }
    }

    pub fn index_layout(&self, limit: usize) -> Vec<IndexNode> {
        self.index.layout(limit)
    }

    pub fn page_layout(&self, limit: usize) -> io::Result<Vec<PageInfo>> {
        self.healthy()?;
        self.snapshot
            .as_ref()
            .map_or_else(|| Ok(Vec::new()), |s| s.layout(limit))
    }
}
