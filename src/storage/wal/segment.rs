//! A segment's identity comes from the authoritative manifest, never the
//! directory listing. The same read-only scanner serves recovery and builders.
use super::{frame_footer, frame_header, invalid, u32_at, u64_at, visit_batch, Recovery};
use super::{FOOTER, HEADER, KEY_LIMIT, MAX_FRAME};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

pub(in crate::storage) const SEGMENT_HEADER: u64 = 48;
const SEGMENT_VERSION: u16 = 1;
const MIN_BATCH: usize = 4 + 13; // operation count, one delete of a zero-length key

fn prologue(store_id: [u8; 16], id: u64, first: u64) -> io::Result<[u8; SEGMENT_HEADER as usize]> {
    if store_id == [0; 16] || id == 0 || first == 0 {
        return Err(invalid("invalid WAL segment identity"));
    }
    let mut bytes = [0; SEGMENT_HEADER as usize];
    bytes[..4].copy_from_slice(b"TWLS");
    bytes[4..6].copy_from_slice(&SEGMENT_VERSION.to_le_bytes());
    bytes[8..24].copy_from_slice(&store_id);
    bytes[24..32].copy_from_slice(&id.to_le_bytes());
    bytes[32..40].copy_from_slice(&first.to_le_bytes());
    // Reserved bytes 6..8 and 40..44 are zero and covered by the checksum.
    let crc = crc32fast::hash(&bytes[..44]);
    bytes[44..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

/// Never overwrite an existing segment, even if it is unreachable. The caller
/// must durably install the directory entry before publishing its manifest.
pub(in crate::storage) fn create_segment(
    path: &Path,
    store_id: [u8; 16],
    id: u64,
    first: u64,
) -> io::Result<File> {
    let header = prologue(store_id, id, first)?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .map_err(crate::storage::checkpoint_error::output)?;
    if let Err(error) = file.write_all(&header).and_then(|_| file.sync_all()) {
        crate::storage::generation_builder::discard_created(&file, path)?;
        return Err(crate::storage::checkpoint_error::output(error));
    }
    Ok(file)
}

fn validate_header(file: &mut File, store_id: [u8; 16], id: u64, first: u64) -> io::Result<()> {
    let mut bytes = [0; SEGMENT_HEADER as usize];
    file.read_exact(&mut bytes)?;
    // The full expected encoding includes both the identity and its CRC.
    if bytes != prologue(store_id, id, first)? {
        return Err(invalid("wrong or corrupt WAL segment header"));
    }
    Ok(())
}

/// Open the active append handle only after the recovery scan succeeds. If
/// trimming a torn suffix, the caller must also reposition this handle.
pub(in crate::storage) fn open_segment(
    path: &Path,
    store_id: [u8; 16],
    id: u64,
    first: u64,
) -> io::Result<File> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    validate_header(&mut file, store_id, id, first)?;
    file.seek(SeekFrom::End(0))?;
    Ok(file)
}

// A partial little-endian integer constrains the low bits. Is there any legal
// completion in [min, max]? All fields here have bounds <= 1 GiB.
fn possible(bytes: &[u8], min: usize, max: usize) -> bool {
    if min > max {
        return false;
    }
    let mut buf = [0; 8];
    buf[..bytes.len()].copy_from_slice(bytes);
    let value = u64::from_le_bytes(buf);
    if value >= min as u64 {
        return value <= max as u64;
    }
    if bytes.len() >= 4 {
        return false;
    }
    let step = 1u64 << (bytes.len() * 8);
    value + (min as u64 - value).div_ceil(step) * step <= max as u64
}

// A short body has no checkable payload CRC. Reject impossible operation
// counts, tags, lengths and trailing space even when a write was interrupted.
// Complete bodies go through the ordinary decoder instead.
fn body_prefix(data: &[u8], size: usize) -> bool {
    if !possible(&data[..data.len().min(4)], 1, (size - 4) / 13) {
        return false;
    }
    if data.len() < 4 {
        return true;
    }
    let count = u32_at(data, 0) as usize;
    let mut offset = 4;
    for remaining in (0..count).rev() {
        let op = &data[offset..];
        if op.is_empty() {
            return true;
        }
        let room = size - offset - 13 * (remaining + 1);
        let delete = op[0] == 0;
        let min_key = if delete && remaining == 0 { room } else { 0 };
        if op[0] > 1 || !possible(&op[1..op.len().min(5)], min_key, room.min(KEY_LIMIT)) {
            return false;
        }
        if op.len() < 5 {
            return true;
        }
        let key = u32_at(op, 1) as usize;
        let min_value = if remaining == 0 { room - key } else { 0 };
        let max_value = if delete { 0 } else { room - key };
        if !possible(&op[5..op.len().min(13)], min_value, max_value) {
            return false;
        }
        if op.len() < 13 {
            return true;
        }
        offset += 13 + key + u64_at(op, 5) as usize;
        if offset >= data.len() {
            return true;
        }
    }
    false
}

/// A sealed tuple is (last sequence, exact bytes including the prologue).
/// Only an active file may have a torn *prefix* of the next frame. We never
/// trim, refence, write, or share a cursor with the active writer. Caller
/// checks the committed high-water mark over the **entire** chain before
/// acting on bytes/torn. Discard visited effects if any later check fails.
pub(in crate::storage) fn scan_segment(
    path: &Path,
    store_id: [u8; 16],
    id: u64,
    first: u64,
    sealed: Option<(u64, u64)>,
    max_frame: usize,
    mut visit: impl FnMut(u64, &[u8]) -> io::Result<()>,
) -> io::Result<Recovery> {
    let mut file = File::open(path)?;
    validate_header(&mut file, store_id, id, first)?;
    let len = file.metadata()?.len();
    if len < SEGMENT_HEADER || sealed.is_some_and(|(last, bytes)| bytes != len || last < first) {
        return Err(invalid("invalid sealed WAL length or interval"));
    }
    let mut offset = SEGMENT_HEADER;
    let mut sequence = first - 1;
    let mut payload = Vec::new();
    while offset < len {
        let seq = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("WAL sequence overflow"))?;
        if sealed.is_some_and(|(last, _)| seq > last) {
            return Err(invalid("past sealed WAL interval"));
        }
        let mut header = [0; HEADER];
        let available = (len - offset).min(HEADER as u64) as usize;
        file.read_exact(&mut header[..available])?;
        let size = u64_at(&header, 16);
        let crc = u32_at(&header, 24);
        if !frame_header(seq, size, crc).starts_with(&header[..available])
            || !possible(&header[16..available.clamp(16, 24)], MIN_BATCH, MAX_FRAME)
        {
            return Err(invalid(format!(
                "bad, out-of-order or oversized WAL header at {offset}"
            )));
        }
        // The WAL format limit is an invariant, while a smaller configured
        // replay limit is only a maintenance refusal. Preserve the partial
        // header validation in either case.
        if max_frame < MAX_FRAME
            && !possible(&header[16..available.clamp(16, 24)], MIN_BATCH, max_frame)
        {
            return Err(crate::storage::checkpoint_error::budget(
                "checkpoint WAL frame byte budget exceeded",
            ));
        }
        if available < HEADER {
            break;
        }
        // Never allocate for missing bytes, including a torn large frame.
        let present = (len - offset - HEADER as u64).min(size) as usize;
        payload.clear();
        payload.try_reserve_exact(present).map_err(|_| {
            crate::storage::CheckpointFailure::Budget
                .error(io::ErrorKind::OutOfMemory, "WAL replay allocation failed")
        })?;
        payload.resize(present, 0);
        file.read_exact(&mut payload)?;
        if present < size as usize {
            if !body_prefix(&payload, size as usize) {
                return Err(invalid(format!("bad torn WAL body at {offset}")));
            }
            break;
        }
        if crc32fast::hash(&payload) != crc {
            return Err(invalid(format!("bad WAL payload checksum at {offset}")));
        }
        visit_batch(&payload, |_, _| Ok(()))?;
        let mut footer = [0; FOOTER];
        let after = offset + HEADER as u64 + size;
        let available = (len - after).min(FOOTER as u64) as usize;
        file.read_exact(&mut footer[..available])?;
        if !frame_footer(seq, crc).starts_with(&footer[..available]) {
            return Err(invalid(format!("bad WAL footer at {offset}")));
        }
        if available < FOOTER {
            break;
        }
        visit(seq, &payload)?;
        sequence = seq;
        offset = after + FOOTER as u64;
    }
    if sealed.is_some_and(|(last, _)| sequence != last || offset != len) {
        return Err(invalid("incomplete sealed WAL interval"));
    }
    if file.metadata()?.len() != len {
        return Err(invalid("WAL length changed during scan"));
    }
    Ok(Recovery {
        sequence,
        batches: sequence - (first - 1),
        torn: len - offset,
        bytes: offset,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::wal::{append, serialize};
    use std::fs;
    use tempfile::tempdir;

    const STORE: [u8; 16] = [3; 16];
    const ID: u64 = 7;
    const FIRST: u64 = 19;

    fn batch() -> io::Result<Vec<u8>> {
        serialize(&[
            (b"a".to_vec(), Some(vec![1, 0, 3])),
            (Vec::new(), Some(Vec::new())),
            (b"a".to_vec(), None),
        ])
    }

    fn scan(path: &Path, sealed: Option<(u64, u64)>) -> io::Result<Recovery> {
        scan_segment(path, STORE, ID, FIRST, sealed, MAX_FRAME, |_, _| Ok(()))
    }

    #[test]
    fn exact_header_required_and_create_never_clobbers() -> io::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("wal");
        assert!(open_segment(&path, STORE, ID, FIRST).is_err());
        assert!(create_segment(&path, [0; 16], ID, FIRST).is_err());
        assert!(create_segment(&path, STORE, 0, FIRST).is_err());
        assert!(create_segment(&path, STORE, ID, 0).is_err());
        assert!(!path.exists());
        drop(create_segment(&path, STORE, ID, FIRST)?);
        assert!(create_segment(&path, STORE, ID, FIRST).is_err());
        let r = scan(&path, None)?;
        assert_eq!(
            (r.bytes, r.sequence, r.batches, r.torn),
            (SEGMENT_HEADER, FIRST - 1, 0, 0)
        );
        assert!(scan(&path, Some((FIRST - 1, r.bytes))).is_err());
        assert!(open_segment(&path, [4; 16], ID, FIRST).is_err());
        assert!(open_segment(&path, STORE, ID + 1, FIRST).is_err());
        assert!(open_segment(&path, STORE, ID, FIRST + 1).is_err());
        let original = fs::read(&path)?;
        for i in 0..original.len() {
            let mut damaged = original.clone();
            damaged[i] ^= 1;
            fs::write(&path, &damaged)?;
            assert!(scan(&path, None).is_err(), "header corruption at {i}");
            fs::write(&path, &original[..i])?;
            assert!(scan(&path, None).is_err(), "header cut at {i}");
        }
        Ok(())
    }

    #[test]
    fn every_torn_prefix_is_read_only_active_only_and_never_visited() -> io::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("wal");
        let body = batch()?;
        let mut out = create_segment(&path, STORE, ID, FIRST)?;
        append(&mut out, FIRST, &body)?;
        let base = out.stream_position()?;
        drop(out);
        let mut out = open_segment(&path, STORE, ID, FIRST)?;
        assert_eq!(out.stream_position()?, base);
        append(&mut out, FIRST + 1, &body)?;
        drop(out);
        let complete = fs::read(&path)?;
        for cut in base as usize + 1..complete.len() {
            let damaged = &complete[..cut];
            fs::write(&path, damaged)?;
            let mut seen = Vec::new();
            let r = scan_segment(&path, STORE, ID, FIRST, None, body.len(), |seq, data| {
                assert_eq!(data, body);
                seen.push(seq);
                Ok(())
            })?;
            assert_eq!(seen, [FIRST]);
            assert_eq!(
                (r.sequence, r.batches, r.bytes, r.torn),
                (FIRST, 1, base, cut as u64 - base)
            );
            assert!(
                scan(&path, Some((FIRST + 1, cut as u64))).is_err(),
                "sealed cut at {cut}"
            );
            assert_eq!(fs::read(&path)?, damaged);
        }
        fs::write(&path, &complete)?;
        let len = complete.len() as u64;
        let result = scan(&path, Some((FIRST + 1, len)))?;
        assert_eq!(
            (result.sequence, result.batches, result.bytes, result.torn),
            (FIRST + 1, 2, len, 0)
        );
        assert!(scan(&path, Some((FIRST, len))).is_err());
        assert!(scan(&path, Some((FIRST + 2, len))).is_err());
        assert!(scan(&path, Some((FIRST + 1, len - 1))).is_err());
        assert!(scan(&path, Some((FIRST + 1, len + 1))).is_err());
        Ok(())
    }

    #[test]
    fn reject_corruption_even_without_a_complete_footer() -> io::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("wal");
        let body = batch()?;
        let mut out = create_segment(&path, STORE, ID, FIRST)?;
        append(&mut out, FIRST, &body)?;
        drop(out);
        let image = fs::read(&path)?;
        let start = SEGMENT_HEADER as usize;
        let end = image.len() - FOOTER;
        // A corrupt frame never reaches the visitor, including a complete
        // body with a damaged checksum followed by a missing footer.
        for i in start..image.len() {
            let mut damaged = image.clone();
            damaged[i] ^= 1;
            let cut = if (start + 16..end).contains(&i) {
                end
            } else {
                i + 1
            };
            fs::write(&path, &damaged[..cut])?;
            assert!(
                scan_segment(&path, STORE, ID, FIRST, None, MAX_FRAME, |_, _| {
                    panic!("delivered corrupt frame, byte {i}")
                })
                .is_err(),
                "accepted damaged prefix at {i}"
            );
        }
        for (i, value) in [(0, 0), (4, 2), (5, 255), (9, 254)] {
            let at = start + HEADER + i;
            let mut damaged = image[..=at].to_vec();
            damaged[at] = value;
            fs::write(&path, &damaged)?;
            assert!(
                scan(&path, None).is_err(),
                "accepted malformed operation at {i}"
            );
        }
        // A valid envelope and CRC alone must not validate a malformed batch.
        let mut bad = body.clone();
        bad[4] = 2;
        fs::write(&path, &image[..start])?;
        append(&mut open_segment(&path, STORE, ID, FIRST)?, FIRST, &bad)?;
        assert!(scan(&path, None).is_err());
        Ok(())
    }

    #[test]
    fn sequence_continuity_caps_and_visitor_failure() -> io::Result<()> {
        let dir = tempdir()?;
        let body = batch()?;
        for series in [
            [FIRST - 1, FIRST],
            [FIRST + 1, FIRST + 2],
            [FIRST, FIRST],
            [FIRST, FIRST + 2],
        ] {
            let path = dir.path().join(format!("wal-{series:?}"));
            let mut out = create_segment(&path, STORE, ID, FIRST)?;
            for seq in series {
                append(&mut out, seq, &body)?;
            }
            assert!(scan(&path, None).is_err());
        }
        let path = dir.path().join("wal");
        let mut out = create_segment(&path, STORE, ID, FIRST)?;
        append(&mut out, FIRST, &body)?;
        let bytes = fs::read(&path)?;
        assert!(
            scan_segment(&path, STORE, ID, FIRST, None, body.len() - 1, |_, _| {
                panic!("visited oversized batch")
            })
            .is_err()
        );
        assert!(
            matches!(scan_segment(&path, STORE, ID, FIRST, None, body.len(), |_, _| {
            Err(io::Error::other("visitor failed"))
        }), Err(e) if e.to_string() == "visitor failed")
        );
        assert_eq!(fs::read(&path)?, bytes);
        for size in [0, (MIN_BATCH - 1) as u64, MAX_FRAME as u64 + 1, u64::MAX] {
            out.set_len(SEGMENT_HEADER)?;
            out.seek(SeekFrom::Start(SEGMENT_HEADER))?;
            out.write_all(&frame_header(FIRST, size, 0))?;
            assert!(
                scan_segment(&path, STORE, ID, FIRST, None, usize::MAX, |_, _| Ok(())).is_err()
            );
        }
        let path = dir.path().join("overflow");
        let mut out = create_segment(&path, STORE, ID, u64::MAX)?;
        append(&mut out, u64::MAX, &body)?;
        let check = || scan_segment(&path, STORE, ID, u64::MAX, None, MAX_FRAME, |_, _| Ok(()));
        assert_eq!(check()?.sequence, u64::MAX);
        out.write_all(b"T")?;
        assert!(check().is_err());
        Ok(())
    }

    #[test]
    fn partial_lengths_can_have_zero_low_bytes() -> io::Result<()> {
        let operations = vec![(vec![0; 256], Some(vec![1; 256])); 256];
        let body = serialize(&operations)?;
        for cut in (0..=17).chain((body.len() - 17)..body.len()) {
            assert!(body_prefix(&body[..cut], body.len()));
        }
        assert!(possible(&[0, 0, 0], MIN_BATCH, 1 << 24));
        assert!(!possible(&[0, 0, 0], MIN_BATCH, (1 << 24) - 1));
        assert!(!possible(&[0, 0, 0, 0], MIN_BATCH, MAX_FRAME));
        Ok(())
    }
}
