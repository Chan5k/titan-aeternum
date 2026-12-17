//! Immutable, compact checkpoint generation. Page 0 contains the committed
//! sequence, physical page count and record count. Every data page has a
//! forward slot directory and a backward-growing cell area. Long values span
//! successive cells, never multiple records per cell. All integers are LE.
use super::{invalid, u16_at, u32_at, u64_at, Entry, Tree, VERSION};
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

pub(super) const SIZE: usize = 4096;
const HEADER: usize = 32;
const SLOT: usize = 4;
const RECORD: usize = 10; // u16 key length + u64 value length
pub(super) const KEY_LIMIT: usize = SIZE - HEADER - SLOT - RECORD;
type Page = [u8; SIZE];

fn checksum(page: &Page) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&page[..28]);
    crc.update(&page[32..]);
    crc.finalize()
}

fn seal(page: &mut Page, number: u64, seq: u64, slots: usize, frontier: usize) {
    page[..4].copy_from_slice(b"TITP");
    page[4..6].copy_from_slice(&VERSION.to_le_bytes());
    page[6..8].copy_from_slice(&(if number == 0 { 0u16 } else { 1 }).to_le_bytes());
    page[8..16].copy_from_slice(&number.to_le_bytes());
    page[16..18].copy_from_slice(&(slots as u16).to_le_bytes());
    page[18..20].copy_from_slice(&(frontier as u16).to_le_bytes());
    page[20..28].copy_from_slice(&seq.to_le_bytes());
    let crc = checksum(page);
    page[28..32].copy_from_slice(&crc.to_le_bytes());
}

fn validate(page: &Page, number: u64, seq: u64) -> io::Result<()> {
    if &page[..4] != b"TITP"
        || u16_at(page, 4) != VERSION
        || u16_at(page, 6) != u16::from(number != 0)
        || u64_at(page, 8) != number
        || u64_at(page, 20) != seq
        || u32_at(page, 28) != checksum(page)
    {
        return Err(invalid(format!(
            "bad storage page {number}: checksum, version, or generation mismatch"
        )));
    }
    let count = u16_at(page, 16) as usize;
    let frontier = u16_at(page, 18) as usize;
    if number == 0 {
        if count != 0 || frontier != SIZE || u32_at(page, 48) != SIZE as u32 {
            return Err(invalid("invalid TITAN page format"));
        }
        return Ok(());
    }
    if count == 0 || HEADER + count * SLOT > frontier || frontier > SIZE {
        return Err(invalid("invalid slot directory"));
    }
    let mut tail = SIZE;
    for i in 0..count {
        let start = u16_at(page, HEADER + SLOT * i) as usize;
        let len = u16_at(page, HEADER + SLOT * i + 2) as usize;
        if start < frontier || len == 0 || start + len != tail {
            return Err(invalid("overlapping or truncated cell"));
        }
        tail = start;
    }
    if tail != frontier {
        return Err(invalid("invalid page free space"));
    }
    Ok(())
}

pub(super) struct Builder {
    file: File,
    max_pages: u64,
    current: Page,
    seq: u64,
    page: u64,
    records: u64,
    slots: usize,
    frontier: usize,
}

impl Builder {
    pub fn create(path: &Path, seq: u64) -> io::Result<Self> {
        Self::bounded(File::create_new(path)?, seq, u64::MAX)
    }

    /// The caller owns cleanup of the newly created file on any write error.
    pub(super) fn bounded(mut file: File, seq: u64, max_bytes: u64) -> io::Result<Self> {
        let max_pages = max_bytes / SIZE as u64;
        if max_pages == 0 {
            return Err(super::checkpoint_error::budget("checkpoint staging byte budget exceeded"));
        }
        file.write_all(&[0; SIZE])?;
        Ok(Self {
            file,
            max_pages,
            current: [0; SIZE],
            seq,
            page: 1,
            records: 0,
            slots: 0,
            frontier: SIZE,
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.slots == 0 {
            return Ok(());
        }
        if self.page >= self.max_pages {
            return Err(super::checkpoint_error::budget("checkpoint staging byte budget exceeded"));
        }
        seal(
            &mut self.current,
            self.page,
            self.seq,
            self.slots,
            self.frontier,
        );
        self.file.write_all(&self.current)?;
        self.page += 1;
        self.current.fill(0);
        self.slots = 0;
        self.frontier = SIZE;
        Ok(())
    }

    pub fn push(&mut self, key: &[u8], mut value: &[u8]) -> io::Result<()> {
        if key.len() > KEY_LIMIT {
            return Err(invalid("key larger than a page"));
        }
        let mut header_len = RECORD + key.len();
        let total = value.len() as u64;
        loop {
            let needed = header_len.max(1);
            if HEADER + (self.slots + 1) * SLOT + needed > self.frontier {
                self.flush()?;
            }
            let slot = HEADER + self.slots * SLOT;
            let take = value.len().min(self.frontier - slot - SLOT - header_len);
            let len = header_len + take;
            self.frontier -= len;
            let start = self.frontier;
            self.current[slot..slot + 2].copy_from_slice(&(start as u16).to_le_bytes());
            self.current[slot + 2..slot + 4].copy_from_slice(&(len as u16).to_le_bytes());
            if header_len != 0 {
                self.current[start..start + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
                self.current[start + 2..start + RECORD].copy_from_slice(&total.to_le_bytes());
                self.current[start + RECORD..start + header_len].copy_from_slice(key);
            }
            self.current[start + header_len..start + len].copy_from_slice(&value[..take]);
            self.slots += 1;
            value = &value[take..];
            if value.is_empty() {
                break;
            }
            header_len = 0;
        }
        self.records += 1;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.flush()?;
        let mut meta = [0; SIZE];
        meta[32..40].copy_from_slice(&self.page.to_le_bytes());
        meta[40..48].copy_from_slice(&self.records.to_le_bytes());
        meta[48..52].copy_from_slice(&(SIZE as u32).to_le_bytes());
        seal(&mut meta, 0, self.seq, 0, SIZE);
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&meta)?;
        self.file.sync_all()
    }
}

// Immutable pages can be shared by readers after releasing the cache mutex.
// A second-chance clock evicts only unpinned cache handles, never writers'
// uncheckpointed records, which live separately in the WAL-backed tree.
struct Frame {
    number: u64,
    page: Arc<Page>,
    referenced: bool,
}

struct Pool {
    file: File,
    frames: Vec<Frame>,
    lookup: HashMap<u64, usize>,
    limit: usize,
    hand: usize,
    hits: u64,
    misses: u64,
}

impl Pool {
    fn page(&mut self, number: u64, seq: u64) -> io::Result<Arc<Page>> {
        if let Some(&i) = self.lookup.get(&number) {
            self.hits += 1;
            self.frames[i].referenced = true;
            return Ok(Arc::clone(&self.frames[i].page));
        }
        self.misses += 1;
        let mut page = [0; SIZE];
        self.file.seek(SeekFrom::Start(number * SIZE as u64))?;
        self.file.read_exact(&mut page)?;
        validate(&page, number, seq)?;
        let page = Arc::new(page);
        let frame = Frame {
            number,
            page: Arc::clone(&page),
            referenced: true,
        };
        let idx = if self.frames.len() < self.limit {
            self.frames.push(frame);
            self.frames.len() - 1
        } else {
            while self.frames[self.hand].referenced {
                self.frames[self.hand].referenced = false;
                self.hand = (self.hand + 1) % self.limit;
            }
            let old = std::mem::replace(&mut self.frames[self.hand], frame);
            self.lookup.remove(&old.number);
            let idx = self.hand;
            self.hand = (self.hand + 1) % self.limit;
            idx
        };
        self.lookup.insert(number, idx);
        Ok(page)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Location {
    page: u64,
    slot: usize,
}

pub(super) struct Snapshot {
    pub seq: u64,
    pub pages: u64,
    pool: Mutex<Pool>,
}

impl Snapshot {
    pub fn open(path: &Path, limit: usize) -> io::Result<(Self, Tree<Entry>)> {
        let mut tree = Tree::new();
        let snapshot = Self::scan(path, limit, None, |key, _, here| {
            tree.put(key, Entry::Clean(here));
            Ok(())
        })?;
        Ok((snapshot, tree))
    }

    /// Validate and visit in key order without building a second base tree.
    /// None visits only keys and locations. Some(n) also reads one value at
    /// a time, rejecting declared lengths above n before buffering any data.
    pub(super) fn scan(
        path: &Path,
        limit: usize,
        max_value: Option<usize>,
        mut visit: impl FnMut(Vec<u8>, &[u8], Location) -> io::Result<()>,
    ) -> io::Result<Self> {
        if limit == 0 {
            return Err(invalid("checkpoint cache must hold at least one page"));
        }
        let mut file = File::open(path)?;
        let mut meta = [0; SIZE];
        file.read_exact(&mut meta)?;
        let seq = u64_at(&meta, 20);
        validate(&meta, 0, seq)?;
        let pages = u64_at(&meta, 32);
        let records = u64_at(&meta, 40);
        if pages.checked_mul(SIZE as u64) != Some(file.metadata()?.len()) {
            return Err(invalid("checkpoint length mismatch"));
        }
        let pool = Mutex::new(Pool {
            file,
            limit,
            frames: Vec::new(),
            lookup: HashMap::new(),
            hand: 0,
            hits: 0,
            misses: 0,
        });
        let snapshot = Self { seq, pages, pool };
        let mut seen = 0u64;
        let mut value = Vec::new();
        let mut cursor = Location { page: 1, slot: 0 };
        let mut last: Option<Vec<u8>> = None;
        while cursor.page < pages {
            let here = cursor;
            value.clear();
            let key = snapshot.walk(
                &mut cursor,
                max_value.map(|_| &mut value),
                max_value.unwrap_or(super::MAX_FRAME),
            )?;
            if last.as_ref().is_some_and(|prev| prev >= &key) {
                return Err(invalid("out-of-order checkpoint keys"));
            }
            last = Some(key.clone());
            visit(key, &value, here)?;
            seen += 1;
        }
        if seen != records {
            return Err(invalid("checkpoint record count mismatch"));
        }
        Ok(snapshot)
    }

    fn walk(
        &self,
        cursor: &mut Location,
        mut out: Option<&mut Vec<u8>>,
        max_value: usize,
    ) -> io::Result<Vec<u8>> {
        let mut key = Vec::new();
        let mut remaining = 0;
        let mut first = true;
        loop {
            if cursor.page >= self.pages {
                return Err(invalid("value extends beyond snapshot"));
            }
            let page = self
                .pool
                .lock()
                .map_err(|_| io::Error::other("page pool poisoned"))?
                .page(cursor.page, self.seq)?;
            let slot = HEADER + cursor.slot * SLOT;
            let p = &page[..];
            let start = u16_at(p, slot) as usize;
            let len = u16_at(p, slot + 2) as usize;
            let mut cell = &p[start..start + len];
            cursor.slot += 1;
            if cursor.slot == u16_at(p, 16) as usize {
                cursor.page += 1;
                cursor.slot = 0;
            }
            if first {
                if cell.len() < RECORD {
                    return Err(invalid("short record header"));
                }
                let key_len = u16_at(cell, 0) as usize;
                remaining = u64_at(cell, 2);
                if RECORD + key_len > cell.len() || remaining > super::MAX_FRAME as u64 {
                    return Err(invalid("invalid record length"));
                }
                if remaining > max_value as u64 {
                    return Err(super::checkpoint_error::budget("checkpoint value byte budget exceeded"));
                }
                key.extend_from_slice(&cell[RECORD..RECORD + key_len]);
                cell = &cell[RECORD + key_len..];
                first = false;
            }
            remaining = remaining
                .checked_sub(cell.len() as u64)
                .ok_or_else(|| invalid("oversized value cell"))?;
            if let Some(bytes) = out.as_deref_mut() {
                bytes.extend_from_slice(cell);
            }
            if remaining == 0 {
                return Ok(key);
            }
        }
    }

    pub fn read(&self, key: &[u8], mut location: Location) -> io::Result<Vec<u8>> {
        let mut value = Vec::new();
        if self.walk(&mut location, Some(&mut value), super::MAX_FRAME)? != key {
            return Err(invalid("index key mismatch"));
        }
        Ok(value)
    }

    pub fn stats(&self) -> (usize, u64, u64) {
        let pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        (pool.frames.len(), pool.hits, pool.misses)
    }
}

impl Snapshot {
    pub fn layout(&self, limit: usize) -> io::Result<Vec<super::PageInfo>> {
        let mut out = Vec::new();
        for id in (1..self.pages).take(limit) {
            let page = self
                .pool
                .lock()
                .map_err(|_| io::Error::other("page pool poisoned"))?
                .page(id, self.seq)?;
            let slots = u16_at(&page[..], 16) as usize;
            let free = u16_at(&page[..], 18) as usize - HEADER - slots * SLOT;
            out.push(super::PageInfo {
                id,
                slots,
                used: SIZE - free,
                capacity: SIZE,
                free,
                fragmented: 0,
            });
        }
        Ok(out)
    }
}
