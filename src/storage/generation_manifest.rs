//! Authoritative generation selector. Only replacement of titan.pages can
//! select a new generation. Neither directory order, ids nor leftover temp
//! files participate in that decision. The owner holds the titan.meta lock.
//!
//! V1 little-endian: magic[8], version:u16, has_checkpoint:u8, sealed_count:u8,
//! store_id[16], epoch:u64, optional Checkpoint, Sealed[sealed_count], Active,
//! SHA-256[32] of all preceding bytes. Descriptors are packed in declaration
//! order. IDs are local to their file family; no paths come from disk.
use super::{invalid, pages, sync_directory, u16_at, u64_at, wal, SNAPSHOT, VERSION};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"TITGEN01";
const FORMAT: u16 = 1;
const HEADER: usize = 36;
const CHECKPOINT: usize = 56;
const SEALED: usize = 32;
const ACTIVE: usize = 16;
const HASH: usize = 32;
pub(super) const MAX_SEALED: usize = 8;
const MIN_BYTES: usize = HEADER + ACTIVE + HASH;
const MAX_BYTES: usize = MIN_BYTES + CHECKPOINT + MAX_SEALED * SEALED;
pub(super) const SELECTOR_TEMP: &str = "titan.pages.selector.next";

pub(super) fn checkpoint_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("checkpoint-{id:016x}.pages"))
}

pub(super) fn wal_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("wal-{id:016x}.seg"))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Checkpoint {
    pub(super) id: u64,
    pub(super) sequence: u64,
    pub(super) length: u64,
    pub(super) sha256: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Sealed {
    pub(super) id: u64,
    pub(super) first: u64,
    pub(super) last: u64,
    pub(super) length: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Active {
    pub(super) id: u64,
    pub(super) first: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Manifest {
    pub(super) store_id: [u8; 16],
    pub(super) epoch: u64,
    pub(super) checkpoint: Option<Checkpoint>,
    pub(super) sealed: Vec<Sealed>,
    pub(super) active: Active,
}

fn regular_size(path: &Path) -> io::Result<u64> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() {
        return Err(invalid(format!("not a regular file: {}", path.display())));
    }
    Ok(meta.len())
}

// Never auto-downgrade a directory with evidence of a lost selector or
// interrupted first conversion. This check is not used to elect a successor.
fn legacy_only(dir: &Path) -> io::Result<Option<Manifest>> {
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.as_encoded_bytes();
        if name.starts_with(b"checkpoint-")
            || name.starts_with(b"wal-")
            || name == SELECTOR_TEMP.as_bytes()
        {
            return Err(invalid("generation artifacts without a valid selector"));
        }
    }
    Ok(None)
}

impl Manifest {
    pub(super) fn validate(&self) -> io::Result<()> {
        if self.store_id == [0; 16] || self.epoch == 0 || self.sealed.len() > MAX_SEALED {
            return Err(invalid("invalid selector identity, epoch or segment count"));
        }
        let mut sequence = 0;
        if let Some(cp) = self.checkpoint {
            if cp.id == 0 || cp.length == 0 || cp.length % pages::SIZE as u64 != 0 {
                return Err(invalid("invalid checkpoint descriptor"));
            }
            sequence = cp.sequence;
        }
        let mut previous_id = 0;
        for seg in &self.sealed {
            if seg.id <= previous_id
                || sequence.checked_add(1) != Some(seg.first)
                || seg.last < seg.first
                || seg.length <= wal::SEGMENT_HEADER
            {
                return Err(invalid(
                    "invalid sealed WAL descriptor or discontinuous suffix",
                ));
            }
            sequence = seg.last;
            previous_id = seg.id;
        }
        if self.active.id <= previous_id || sequence.checked_add(1) != Some(self.active.first) {
            return Err(invalid(
                "invalid active WAL descriptor or discontinuous suffix",
            ));
        }
        Ok(())
    }

    // Preflight every dependency before opening the mutable WAL. The page
    // loader still verifies the checkpoint digest / sequence and WAL recovery
    // verifies segment identities, frame sequences, contents and the fence.
    fn preflight(&self, dir: &Path) -> io::Result<()> {
        if let Some(cp) = self.checkpoint {
            if regular_size(&checkpoint_path(dir, cp.id))? != cp.length {
                return Err(invalid("selected checkpoint length mismatch"));
            }
        }
        for seg in &self.sealed {
            if regular_size(&wal_path(dir, seg.id))? != seg.length {
                return Err(invalid("selected sealed WAL length mismatch"));
            }
        }
        if regular_size(&wal_path(dir, self.active.id))? < wal::SEGMENT_HEADER {
            return Err(invalid("truncated active WAL header"));
        }
        Ok(())
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        self.validate()?;
        let mut out = Vec::with_capacity(MAX_BYTES);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&FORMAT.to_le_bytes());
        out.push(u8::from(self.checkpoint.is_some()));
        out.push(self.sealed.len() as u8);
        out.extend_from_slice(&self.store_id);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        if let Some(cp) = self.checkpoint {
            out.extend_from_slice(&cp.id.to_le_bytes());
            out.extend_from_slice(&cp.sequence.to_le_bytes());
            out.extend_from_slice(&cp.length.to_le_bytes());
            out.extend_from_slice(&cp.sha256);
        }
        for seg in &self.sealed {
            for field in [seg.id, seg.first, seg.last, seg.length] {
                out.extend_from_slice(&field.to_le_bytes());
            }
        }
        out.extend_from_slice(&self.active.id.to_le_bytes());
        out.extend_from_slice(&self.active.first.to_le_bytes());
        let hash = Sha256::digest(&out);
        out.extend_from_slice(&hash);
        Ok(out)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if !(MIN_BYTES..=MAX_BYTES).contains(&bytes.len())
            || &bytes[..8] != MAGIC
            || u16_at(bytes, 8) != FORMAT
        {
            return Err(invalid("bad generation selector size, magic or version"));
        }
        let present = usize::from(bytes[10]);
        let count = usize::from(bytes[11]);
        if present > 1
            || count > MAX_SEALED
            || bytes.len() != MIN_BYTES + present * CHECKPOINT + count * SEALED
        {
            return Err(invalid("noncanonical generation selector layout"));
        }
        let (body, hash) = bytes.split_at(bytes.len() - HASH);
        if &Sha256::digest(body)[..] != hash {
            return Err(invalid("generation selector checksum mismatch"));
        }
        // Every slice below is bounded by the exact size check above.
        let mut pos = HEADER;
        let checkpoint = (present == 1).then(|| {
            let start = pos;
            pos += CHECKPOINT;
            Checkpoint {
                id: u64_at(body, start),
                sequence: u64_at(body, start + 8),
                length: u64_at(body, start + 16),
                sha256: body[start + 24..pos]
                    .try_into()
                    .expect("fixed digest width"),
            }
        });
        let mut sealed = Vec::with_capacity(count);
        for _ in 0..count {
            sealed.push(Sealed {
                id: u64_at(body, pos),
                first: u64_at(body, pos + 8),
                last: u64_at(body, pos + 16),
                length: u64_at(body, pos + 24),
            });
            pos += SEALED;
        }
        let selector = Self {
            store_id: body[12..28].try_into().expect("fixed store id width"),
            epoch: u64_at(body, 28),
            checkpoint,
            sealed,
            active: Active {
                id: u64_at(body, pos),
                first: u64_at(body, pos + 8),
            },
        };
        selector.validate()?;
        Ok(selector)
    }

    /// None selects the *legacy parser*, never unvalidated legacy data.
    pub(super) fn read(dir: &Path) -> io::Result<Option<Self>> {
        let path = dir.join(SNAPSHOT);
        let len = match regular_size(&path) {
            Ok(len) => len,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return legacy_only(dir),
            Err(e) => return Err(e),
        };
        let mut file = File::open(path)?;
        let mut prefix = [0; 8];
        file.read_exact(&mut prefix)?;
        if &prefix[..4] == b"TITP"
            && u16_at(&prefix, 4) == VERSION
            && u16_at(&prefix, 6) == 0
            && len % pages::SIZE as u64 == 0
        {
            return legacy_only(dir);
        }
        if &prefix != MAGIC || !(MIN_BYTES as u64..=MAX_BYTES as u64).contains(&len) {
            return Err(invalid("unknown or malformed titan.pages"));
        }
        let mut bytes = vec![0; len as usize];
        bytes[..8].copy_from_slice(&prefix);
        file.read_exact(&mut bytes[8..])?;
        let selector = Self::decode(&bytes)?;
        selector.preflight(dir)?;
        Ok(Some(selector))
    }

    /// Caller holds exclusive ownership, has synced each dependency's data
    /// and validated the transition. On error poison the owner, keep both
    /// recovery paths and reopen; the rename might already be visible.
    pub(super) fn publish(&self, dir: &Path) -> io::Result<()> {
        self.publish_inner(dir, false)
    }

    pub(super) fn publish_checkpoint(&self, dir: &Path) -> io::Result<()> {
        self.publish_inner(dir, true)
    }

    fn publish_inner(&self, dir: &Path, _checkpoint: bool) -> io::Result<()> {
        let bytes = self.encode()?;
        self.preflight(dir)?;
        sync_directory(dir)?; // make dependency names durable before the switch
        let staging = dir.join(SELECTOR_TEMP);
        let mut file = File::create_new(&staging)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        #[cfg(test)]
        super::phase5_failpoints::at("selector.synced");
        fs::rename(staging, dir.join(SNAPSHOT))?;
        #[cfg(test)]
        super::phase5_failpoints::at("selector.renamed");
        #[cfg(feature = "velocity-checkpoint-test-hooks")]
        if _checkpoint {
            super::generation_test_hooks::pause("pause_sync", "paused_sync", || Ok(()))?;
            super::generation_test_hooks::fail_if_set("fail_sync")?;
        }
        sync_directory(dir)?;
        #[cfg(test)]
        super::phase5_failpoints::at("selector.published");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn empty() -> Manifest {
        Manifest {
            store_id: [0xa7; 16],
            epoch: 42,
            checkpoint: None,
            sealed: vec![],
            active: Active { id: 1, first: 1 },
        }
    }

    fn full(n: usize) -> Manifest {
        Manifest {
            checkpoint: Some(Checkpoint {
                id: 5,
                sequence: 10,
                length: pages::SIZE as u64,
                sha256: [0xad; 32],
            }),
            sealed: (0..n as u64)
                .map(|i| Sealed {
                    id: i + 1,
                    first: 11 + i,
                    last: 11 + i,
                    length: 256,
                })
                .collect(),
            active: Active {
                id: n as u64 + 1,
                first: n as u64 + 11,
            },
            ..empty()
        }
    }

    #[test]
    fn v1_layout_roundtrip_and_bounds() -> io::Result<()> {
        // Generated independently using Python struct.pack('<8sHBB16sQQQ', ...).
        let minimal = empty().encode()?;
        assert_eq!(minimal.len(), 84);
        assert_eq!(
            minimal[52..]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            "c769b9782978c8f3494c112eb2c04b71fc67d2241f431f33902a27dfbf6714b0"
        );
        assert_eq!(Manifest::decode(&minimal)?, empty());
        for count in 0..=MAX_SEALED {
            let m = full(count);
            assert_eq!(Manifest::decode(&m.encode()?)?, m);
        }
        let bytes = full(MAX_SEALED).encode()?;
        assert_eq!(bytes.len(), 396);
        assert!(full(MAX_SEALED + 1).encode().is_err());
        for i in 0..bytes.len() {
            assert!(Manifest::decode(&bytes[..i]).is_err());
            let mut corrupt = bytes.clone();
            corrupt[i] ^= 0x80;
            assert!(Manifest::decode(&corrupt).is_err(), "byte {i}");
        }
        Ok(())
    }

    #[test]
    fn invalid_but_checksummed_selectors_are_rejected() -> io::Result<()> {
        fn reseal(buf: &mut [u8]) {
            let (body, hash) = buf.split_at_mut(buf.len() - HASH);
            hash.copy_from_slice(&Sha256::digest(body));
        }
        let bytes = full(2).encode()?;
        let a = HEADER + CHECKPOINT;
        let b = a + SEALED;
        let active = b + SEALED;
        for (pos, value) in [
            (0, 0),
            (8, 2),
            (10, 2),
            (11, 1),
            (11, 255),
            (28, 0), // magic, version, flags, count, epoch
            (HEADER, 0),
            (HEADER + 16, 1), // zero id, misaligned pages
            (a, 0),
            (a + 8, 10),
            (a + 8, 12),
            (a + 16, 10),
            (a + 25, 0),
            (b, 1),
            (b + 8, 11),
            (b + 8, 13), // repeated id, overlap, gap
            (active, 2),
            (active + 8, 12),
            (active + 8, 14),
        ] {
            let mut invalid = bytes.clone();
            invalid[pos] = value;
            reseal(&mut invalid);
            assert!(Manifest::decode(&invalid).is_err(), "offset {pos}={value}");
        }
        for range in [12..28, HEADER + 8..HEADER + 16, b + 16..b + 24] {
            let mut invalid = bytes.clone();
            let byte = if range.start == 12 { 0 } else { 255 };
            invalid[range].fill(byte);
            reseal(&mut invalid);
            assert!(Manifest::decode(&invalid).is_err());
        }
        let mut trailing = bytes;
        trailing.insert(active, 0);
        reseal(&mut trailing);
        assert!(Manifest::decode(&trailing).is_err());
        Ok(())
    }

    #[test]
    fn no_implicit_fallback_with_ambiguous_authority() -> io::Result<()> {
        for artifact in [
            SELECTOR_TEMP,
            "wal-0000000000000001.seg",
            "checkpoint-0000000000000001.pages",
        ] {
            let tmp = tempdir()?;
            let dir = tmp.path();
            let target = dir.join(SNAPSHOT);
            let orphan = dir.join(artifact);
            assert_eq!(Manifest::read(dir)?, None);
            fs::write(&orphan, b"ignored")?;
            assert!(Manifest::read(dir).is_err());
            pages::Builder::create(&target, 7)?.finish()?;
            assert!(Manifest::read(dir).is_err());
            fs::remove_file(&orphan)?;
            assert_eq!(Manifest::read(dir)?, None);
            let mut page = fs::read(&target)?;
            page[4] = 2;
            fs::write(&target, page)?;
            assert!(Manifest::read(dir).is_err());
            fs::write(&target, b"UNKNOWN!")?;
            assert!(Manifest::read(dir).is_err());
        }
        Ok(())
    }

    // Create genuine pages and WAL bytes. Manifest::read checks dependencies;
    // verifying frame contents and page hashes is a separate recovery step.
    fn stage(dir: &Path) -> io::Result<Manifest> {
        let mut m = full(1);
        let cp = m.checkpoint.as_mut().unwrap();
        let path = checkpoint_path(dir, cp.id);
        pages::Builder::create(&path, cp.sequence)?.finish()?;
        cp.sha256 = Sha256::digest(fs::read(&path)?).into();
        let seg = &mut m.sealed[0];
        let mut log = wal::create_segment(&wal_path(dir, seg.id), m.store_id, seg.id, seg.first)?;
        let batch = wal::serialize(&[(b"k".to_vec(), Some(b"v".to_vec()))])?;
        wal::append(&mut log, seg.first, &batch)?;
        seg.length = log.metadata()?.len();
        wal::create_segment(
            &wal_path(dir, m.active.id),
            m.store_id,
            m.active.id,
            m.active.first,
        )?;
        Ok(m)
    }

    #[test]
    fn only_durable_selector_is_authoritative_and_fence_lock_survives() -> io::Result<()> {
        let tmp = tempdir()?;
        let dir = tmp.path();
        let fence = dir.join("titan.meta");
        let mut lock = wal::Fence::open(&fence)?;
        lock.advance(11)?;
        let original = fs::read(&fence)?;
        let m = stage(dir)?;
        m.publish(dir)?;
        assert_eq!(Manifest::read(dir)?, Some(m.clone()));
        let mut newer = m.clone();
        newer.epoch += 1;
        let staging = dir.join(SELECTOR_TEMP);
        fs::write(&staging, newer.encode()?)?;
        fs::write(wal_path(dir, 99), b"orphan")?;
        assert_eq!(
            newer.publish(dir).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&staging)?, newer.encode()?);
        assert_eq!(Manifest::read(dir)?, Some(m));
        fs::remove_file(&staging)?;
        newer.publish(dir)?;
        assert_eq!(Manifest::read(dir)?, Some(newer));
        assert_eq!(fs::read(&fence)?, original);
        assert!(wal::Fence::open(&fence).is_err());
        drop(lock);
        Ok(())
    }

    #[test]
    fn every_selected_dependency_is_required_before_recovery_or_publish() -> io::Result<()> {
        let tmp = tempdir()?;
        let dir = tmp.path();
        let m = stage(dir)?;
        m.publish(dir)?;
        let old_selector = fs::read(dir.join(SNAPSHOT))?;
        let mut newer = m.clone();
        newer.epoch += 1;
        for path in [checkpoint_path(dir, 5), wal_path(dir, 1), wal_path(dir, 2)] {
            let bytes = fs::read(&path)?;
            fs::remove_file(&path)?;
            assert!(Manifest::read(dir).is_err());
            assert!(newer.publish(dir).is_err());
            assert!(!path.try_exists()?);
            fs::write(&path, &bytes[..bytes.len() - 1])?;
            assert!(Manifest::read(dir).is_err());
            assert!(newer.publish(dir).is_err());
            assert_eq!(fs::read(dir.join(SNAPSHOT))?, old_selector);
            fs::write(&path, bytes)?;
            assert_eq!(Manifest::read(dir)?, Some(m.clone()));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn selector_and_dependencies_cannot_be_symbolic_links() -> io::Result<()> {
        let tmp = tempdir()?;
        let dir = tmp.path();
        stage(dir)?.publish(dir)?;
        for path in [
            dir.join(SNAPSHOT),
            checkpoint_path(dir, 5),
            wal_path(dir, 1),
            wal_path(dir, 2),
        ] {
            let moved = dir.join("alias");
            fs::rename(&path, &moved)?;
            std::os::unix::fs::symlink(&moved, &path)?;
            assert!(Manifest::read(dir).is_err());
            fs::remove_file(&path)?;
            fs::rename(&moved, &path)?;
        }
        Ok(())
    }
}
