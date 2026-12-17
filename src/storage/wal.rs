//! WAL = contiguous committed batches. The redundant durable sequence fence
//! distinguishes a torn *unacknowledged* suffix from the loss of an entire
//! acknowledged frame, which an ordinary per-frame CRC cannot detect.
use super::{invalid, u16_at, u32_at, u64_at, BatchOp, Entry, Tree, KEY_LIMIT, MAX_FRAME, VERSION};
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

mod segment;
pub(super) use segment::{create_segment, open_segment, scan_segment, SEGMENT_HEADER};

const HEADER: usize = 32;
const FOOTER: usize = 16;
const SECTOR: usize = super::pages::SIZE;
const MAGIC: &[u8; 4] = b"TWL1";

pub(super) struct Fence {
    // One writer per store. The OS releases this lock on process death.
    file: File,
    pub sequence: u64,
}

impl Drop for Fence {
    fn drop(&mut self) {
        // Release only after the other Store handles are dropped. On Linux
        // close alone may leave a temporary fork/exec alias holding flock.
        // On unclean exit the OS still releases the last open description.
        let _ = self.file.unlock();
    }
}

impl Fence {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock().map_err(io::Error::from)?;
        let mut file = file;
        let sequence = read_fence(&mut file)?.unwrap_or(0);
        Ok(Self { file, sequence })
    }

    pub fn advance(&mut self, sequence: u64) -> io::Result<()> {
        let mut buf = [0; SECTOR];
        buf[..4].copy_from_slice(b"TFNC");
        buf[4..6].copy_from_slice(&VERSION.to_le_bytes());
        buf[8..16].copy_from_slice(&sequence.to_le_bytes());
        let hash = crc32fast::hash(&buf[..SECTOR - 4]);
        buf[SECTOR - 4..].copy_from_slice(&hash.to_le_bytes());
        self.file
            .seek(SeekFrom::Start((sequence % 2) * SECTOR as u64))?;
        #[cfg(test)]
        super::phase5_failpoints::at("fence.before_write");
        self.file.write_all(&buf)?;
        #[cfg(test)]
        super::phase5_failpoints::at("fence.written");
        self.file.sync_all()?;
        #[cfg(test)]
        super::phase5_failpoints::at("fence.synced");
        self.sequence = sequence;
        Ok(())
    }

    pub fn empty(&self) -> io::Result<bool> {
        Ok(self.file.metadata()?.len() == 0)
    }
}

// Parse the exact same physical fence for normal recovery and read-only lab
// admission. Admission never creates or advances this file.
fn read_fence(file: &mut File) -> io::Result<Option<u64>> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(None);
    }
    if len > (SECTOR * 2) as u64 {
        return Err(invalid("invalid commit fence size"));
    }
    let mut bytes = vec![0; len as usize];
    file.read_exact(&mut bytes)?;
    let mut sequence = None;
    for (i, slot) in bytes.chunks_exact(SECTOR).enumerate() {
        if &slot[..4] == b"TFNC"
            && u16_at(slot, 4) == VERSION
            && u32_at(slot, SECTOR - 4) == crc32fast::hash(&slot[..SECTOR - 4])
        {
            let seq = u64_at(slot, 8);
            if (seq % 2) as usize != i {
                return Err(invalid("misplaced commit fence"));
            }
            sequence = Some(sequence.unwrap_or(0).max(seq));
        }
    }
    sequence.map(Some).ok_or_else(|| invalid("no valid commit fence"))
}

pub(super) fn payload_size(ops: &[BatchOp]) -> io::Result<usize> {
    let bad = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "oversized TITAN storage batch or key",
        )
    };
    let mut size = 4usize;
    for (key, value) in ops {
        let n = value.as_ref().map_or(0, Vec::len);
        if key.len() > KEY_LIMIT || n > MAX_FRAME || 13 + key.len() + n > MAX_FRAME - size {
            return Err(bad());
        }
        size += 13 + key.len() + n;
    }
    Ok(size)
}

pub(super) fn serialize(ops: &[BatchOp]) -> io::Result<Vec<u8>> {
    let mut data = Vec::with_capacity(payload_size(ops)?);
    data.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for (key, value) in ops {
        data.push(u8::from(value.is_some()));
        data.extend_from_slice(&(key.len() as u32).to_le_bytes());
        let bytes = value.as_deref().unwrap_or_default();
        data.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        data.extend_from_slice(key);
        data.extend_from_slice(bytes);
    }
    Ok(data)
}

// A segmented log uses exactly the legacy frame encoding after its prologue.
// The scanner checks even partial headers/footers against the same encoding.
fn frame_header(sequence: u64, size: u64, crc: u32) -> [u8; HEADER] {
    let mut header = [0; HEADER];
    header[..4].copy_from_slice(MAGIC);
    header[4..6].copy_from_slice(&VERSION.to_le_bytes());
    header[8..16].copy_from_slice(&sequence.to_le_bytes());
    header[16..24].copy_from_slice(&size.to_le_bytes());
    header[24..28].copy_from_slice(&crc.to_le_bytes());
    let head_crc = crc32fast::hash(&header[..28]);
    header[28..].copy_from_slice(&head_crc.to_le_bytes());
    header
}

fn frame_footer(sequence: u64, crc: u32) -> [u8; FOOTER] {
    let mut footer = [0; FOOTER];
    footer[..4].copy_from_slice(b"DONE");
    footer[4..12].copy_from_slice(&sequence.to_le_bytes());
    footer[12..].copy_from_slice(&crc.to_le_bytes());
    footer
}

pub(super) fn append(file: &mut File, sequence: u64, data: &[u8]) -> io::Result<u64> {
    let crc = crc32fast::hash(data);
    let header = frame_header(sequence, data.len() as u64, crc);
    let footer = frame_footer(sequence, crc);
    #[cfg(test)]
    super::phase5_failpoints::at("wal.before_append");
    file.write_all(&header)?;
    #[cfg(test)]
    super::phase5_failpoints::at("wal.header");
    file.write_all(data)?;
    #[cfg(test)]
    super::phase5_failpoints::at("wal.payload");
    file.write_all(&footer)?;
    #[cfg(test)]
    super::phase5_failpoints::at("wal.appended");
    file.sync_all()?;
    #[cfg(test)]
    super::phase5_failpoints::at("wal.synced");
    Ok((HEADER + data.len() + FOOTER) as u64)
}

pub(super) fn mutate(
    index: &mut Tree<Entry>,
    dirty: &mut HashSet<Vec<u8>>,
    key: &[u8],
    value: Option<&[u8]>,
) {
    dirty.insert(key.to_vec());
    if let Some(bytes) = value {
        index.put(key.to_vec(), Entry::Dirty(bytes.to_vec()));
    } else {
        index.delete(key);
    }
}

pub(super) fn decode(
    data: &[u8],
    index: &mut Tree<Entry>,
    dirty: &mut HashSet<Vec<u8>>,
) -> io::Result<()> {
    visit_batch(data, |key, value| {
        mutate(index, dirty, key, value);
        Ok(())
    })
}

/// Visit one validated operation at a time without allocating an owned batch.
/// As with legacy recovery, discard all effects on any decoding error.
pub(super) fn visit_batch<'a>(
    data: &'a [u8],
    mut visit: impl FnMut(&'a [u8], Option<&'a [u8]>) -> io::Result<()>,
) -> io::Result<()> {
    if data.len() < 4 {
        return Err(invalid("short batch"));
    }
    let count = u32_at(data, 0);
    let mut src = &data[4..];
    if count == 0 {
        return Err(invalid("empty WAL batch"));
    }
    for _ in 0..count {
        if src.len() < 13 {
            return Err(invalid("truncated operation"));
        }
        let tag = src[0];
        let k = u32_at(src, 1) as usize;
        let v = u64_at(src, 5);
        if tag > 1
            || (tag == 0 && v != 0)
            || k > KEY_LIMIT
            || v > MAX_FRAME as u64
            || src.len() < 13 + k + v as usize
        {
            return Err(invalid("bad operation length or type"));
        }
        let stop = 13 + k + v as usize;
        let value = (tag != 0).then_some(&src[13 + k..stop]);
        visit(&src[13..13 + k], value)?;
        src = &src[stop..];
    }
    if !src.is_empty() {
        return Err(invalid("extra bytes in batch"));
    }
    Ok(())
}

pub(super) struct Recovery {
    pub sequence: u64,
    pub batches: u64,
    pub torn: u64,
    pub bytes: u64,
}

// Shared physical validation and in-memory replay. All filesystem repair is
// kept in recover(), not in this read-only scanner.
fn scan_replay(
    file: &mut File,
    fence_sequence: u64,
    checkpoint: u64,
    index: &mut Tree<Entry>,
    dirty: &mut HashSet<Vec<u8>>,
) -> io::Result<Recovery> {
    let mut sequence = checkpoint;
    let mut last: Option<u64> = None;
    let mut offset = 0;
    let len = file.metadata()?.len();
    while offset < len {
        let mut header = [0; HEADER];
        let available = (len - offset).min(HEADER as u64) as usize;
        file.read_exact(&mut header[..available])?;
        if available < HEADER {
            let prefix = available.min(MAGIC.len());
            if header[..prefix] != MAGIC[..prefix] {
                return Err(invalid("garbage at end of WAL"));
            }
            break;
        }
        if &header[..4] != MAGIC
            || u16_at(&header, 4) != VERSION
            || u16_at(&header, 6) != 0
            || u32_at(&header, 28) != crc32fast::hash(&header[..28])
        {
            return Err(invalid(format!("bad WAL header at {offset}")));
        }
        let seq = u64_at(&header, 8);
        let size = u64_at(&header, 16);
        let crc = u32_at(&header, 24);
        if seq == 0
            || last.is_some_and(|prev| prev.checked_add(1) != Some(seq))
            || seq > sequence.saturating_add(1)
            || size > MAX_FRAME as u64
            || size < 4
        {
            return Err(invalid(format!(
                "out-of-order or invalid WAL frame at {offset}"
            )));
        }
        let frame_size = (HEADER + FOOTER) as u64 + size;
        if frame_size > len - offset {
            break;
        }
        let mut payload = vec![0; size as usize];
        file.read_exact(&mut payload)?;
        let mut footer = [0; FOOTER];
        file.read_exact(&mut footer)?;
        if crc32fast::hash(&payload) != crc
            || &footer[..4] != b"DONE"
            || u64_at(&footer, 4) != seq
            || u32_at(&footer, 12) != crc
        {
            return Err(invalid(format!("corrupt WAL frame at {offset}")));
        }
        // A crash between checkpoint publication and WAL truncation leaves
        // old frames. Verify their sequence and CRC, but never replay them.
        if seq > checkpoint {
            decode(&payload, index, dirty)?;
            #[cfg(test)]
            super::phase5_failpoints::at("recover.decoded");
            sequence = seq;
        }
        last = Some(seq);
        offset += frame_size;
    }
    #[cfg(test)]
    super::phase5_failpoints::at("recover.scanned");
    if sequence < fence_sequence {
        return Err(invalid(format!(
            "missing committed data: found {sequence}, expected at least {}",
            fence_sequence
        )));
    }
    // A published checkpoint can coexist with only a *prefix* of its old
    // WAL if the truncate was interrupted. Drop that prefix entirely so a
    // later append cannot leave a permanent sequence gap on the next boot.
    let retained = if sequence == checkpoint { 0 } else { offset };
    Ok(Recovery {
        sequence,
        batches: sequence - checkpoint,
        torn: len - offset,
        bytes: retained,
    })
}

#[cfg(feature = "convergence-typed-one-voter-lab")]
pub(super) fn inspect_lab(
    mut fence: File,
    wal: &mut File,
    index: &mut Tree<Entry>,
    dirty: &mut HashSet<Vec<u8>>,
) -> io::Result<()> {
    let sequence = read_fence(&mut fence)?.ok_or_else(|| invalid("typed lab fence is empty"))?;
    scan_replay(wal, sequence, 0, index, dirty)?;
    Ok(())
}

pub(super) fn recover(
    file: &mut File,
    fence: &mut Fence,
    checkpoint: u64,
    index: &mut Tree<Entry>,
    dirty: &mut HashSet<Vec<u8>>,
) -> io::Result<Recovery> {
    let len = file.metadata()?.len();
    let report = scan_replay(file, fence.sequence, checkpoint, index, dirty)?;
    let retained = report.bytes;

    if retained < len {
        #[cfg(test)]
        super::phase5_failpoints::at("recover.before_trim");
        file.set_len(retained)?;
        #[cfg(test)]
        super::phase5_failpoints::at("recover.trimmed");
        file.sync_all()?;
    }
    #[cfg(test)]
    super::phase5_failpoints::at("recover.log_ready");
    file.seek(SeekFrom::Start(retained))?;
    if report.sequence > fence.sequence {
        file.sync_all()?;
        #[cfg(test)]
        super::phase5_failpoints::at("recover.log_synced");
        fence.advance(report.sequence)?;
        #[cfg(test)]
        super::phase5_failpoints::at("recover.refenced");
    }
    Ok(report)
}

// flock is tied to the open file description on Linux. An inherited
// descriptor may briefly survive in a concurrently starting child even
// with close-on-exec, and a cloned File reproduces that retention without
// timing, fork or a dependency on the OS process scheduler.
#[cfg(target_os = "linux")]
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn dropping_fence_releases_lock_despite_shared_description() -> io::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("fence");
        let mut fence = Fence::open(&path)?;
        fence.advance(1)?;
        let inherited = fence.file.try_clone()?;
        let err = match Fence::open(&path) {
            Ok(_) => panic!("a second writer acquired a live fence"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        drop(fence);
        let reopened = Fence::open(&path)?;
        assert_eq!(reopened.sequence, 1);
        assert!(inherited.metadata()?.len() > 0);
        Ok(())
    }
}
