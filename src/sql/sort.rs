//! Stable external merge sorting. Runs use private, create-new files and
//! checksummed records. The workspace limit covers sort tuples, not the
//! materialized source relation or returned JSON payload.
use super::*;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;

const RUN_BYTES: usize = 4 * 1024 * 1024;
const MAX_OUTPUT: usize = 128 * 1024 * 1024;
type Entry = (Row, Row);

pub(super) fn size(row: &[V]) -> usize {
    row.iter().fold(48usize, |b, v| {
        b.saturating_add(32 + v.as_str().map_or(0, str::len))
    })
}

fn ordered(a: &Entry, b: &Entry, reverse: &[bool]) -> Ordering {
    for ((x, y), desc) in a.0.iter().zip(&b.0).zip(reverse) {
        // Key types are checked before accepting a tuple.
        let result = cmp(x, y).expect("homogeneous sort key");
        if !result.is_eq() {
            return if *desc { result.reverse() } else { result };
        }
    }
    Ordering::Equal
}

#[derive(Default)]
struct TempRun {
    path: PathBuf,
    remaining: usize,
    reader: Option<BufReader<File>>,
    head: Option<Entry>,
}
impl Drop for TempRun {
    fn drop(&mut self) {
        drop(self.reader.take());
        let _ = std::fs::remove_file(&self.path);
    }
}
impl TempRun {
    fn write(entries: &[Entry]) -> R<Self> {
        let path =
            std::env::temp_dir().join(format!("titan-sort-{:032x}.run", rand::random::<u128>()));
        let mut options = OpenOptions::new();
        options.create_new(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(&path)
            .map_err(|e| format!("opening sort run: {e}"))?;
        let mut run = Self {
            path,
            remaining: entries.len(),
            reader: None,
            head: None,
        };
        let mut writer = BufWriter::new(file);
        for tuple in entries {
            let bytes = serde_json::to_vec(tuple).map_err(|e| e.to_string())?;
            if bytes.len() > MAX_OUTPUT {
                return Err("sort tuple too large".into());
            }
            let length = (bytes.len() as u32).to_le_bytes();
            let checksum = crc32fast::hash(&bytes).to_le_bytes();
            writer
                .write_all(&length)
                .and_then(|_| writer.write_all(&checksum))
                .and_then(|_| writer.write_all(&bytes))
                .map_err(|e| format!("writing sort run: {e}"))?;
        }
        let mut file = writer.into_inner().map_err(|e| e.to_string())?;
        std::io::Seek::rewind(&mut file).map_err(|e| e.to_string())?;
        run.reader = Some(BufReader::new(file));
        run.advance()?;
        Ok(run)
    }
    fn advance(&mut self) -> R<()> {
        if self.remaining == 0 {
            self.head = None;
            return Ok(());
        }
        let input = self.reader.as_mut().ok_or("missing sort run")?;
        let mut len = [0u8; 4];
        let mut crc = [0u8; 4];
        input
            .read_exact(&mut len)
            .and_then(|_| input.read_exact(&mut crc))
            .map_err(|_| "truncated sort header")?;
        let n = u32::from_le_bytes(len) as usize;
        if n > MAX_OUTPUT {
            return Err("invalid sort run length".into());
        }
        let mut bytes = vec![0; n];
        input
            .read_exact(&mut bytes)
            .map_err(|_| "truncated sort tuple")?;
        if crc32fast::hash(&bytes) != u32::from_le_bytes(crc) {
            return Err("sort tuple checksum mismatch".into());
        }
        self.head = Some(serde_json::from_slice(&bytes).map_err(|_| "invalid sort tuple")?);
        self.remaining -= 1;
        Ok(())
    }
}

pub(super) struct SortBuffer {
    entries: Vec<Entry>,
    runs: Vec<TempRun>,
    reverse: Vec<bool>,
    types: Vec<V>,
    total: usize,
    resident: usize,
    count: usize,
    spill: bool,
}
impl SortBuffer {
    pub fn new(reverse: Vec<bool>, spill: bool) -> Self {
        Self {
            spill,
            entries: vec![],
            runs: vec![],
            types: vec![V::Null; reverse.len()],
            reverse,
            total: 0,
            resident: 0,
            count: 0,
        }
    }
    pub fn len(&self) -> usize {
        self.count
    }
    pub fn push(&mut self, keys: Row, row: Row) -> R<()> {
        for (prev, v) in self.types.iter_mut().zip(&keys) {
            if prev.is_null() {
                *prev = v.clone()
            } else if !v.is_null() {
                cmp(prev, v)?;
            }
        }
        let bytes = size(&keys) + size(&row);
        self.total = self.total.saturating_add(bytes);
        if self.total > MAX_OUTPUT {
            return Err("result exceeds 128 MiB memory budget; narrow the query".into());
        }
        if self.spill
            && !self.reverse.is_empty()
            && !self.entries.is_empty()
            && self.resident + bytes > RUN_BYTES
        {
            self.spill()?
        }
        self.entries.push((keys, row));
        self.resident += bytes;
        self.count += 1;
        Ok(())
    }
    fn spill(&mut self) -> R<()> {
        self.entries.sort_by(|a, b| ordered(a, b, &self.reverse));
        self.runs
            .push(TempRun::write(&self.entries).map_err(|e| format!("sort run I/O: {e}"))?);
        self.entries.clear();
        self.resident = 0;
        Ok(())
    }
    pub fn finish(mut self) -> R<(Vec<Row>, usize)> {
        if self.runs.is_empty() {
            if !self.reverse.is_empty() {
                self.entries.sort_by(|a, b| ordered(a, b, &self.reverse));
            }
            return Ok((self.entries.into_iter().map(|(_, r)| r).collect(), 0));
        }
        self.spill()?;
        let mut output = Vec::with_capacity(self.count);
        // Under the total-output budget there are at most a few dozen runs.
        // Ties prefer earlier runs, preserving original input ordering.
        while output.len() < self.count {
            let i = self
                .runs
                .iter()
                .enumerate()
                .filter_map(|(i, r)| r.head.as_ref().map(|e| (i, e)))
                .min_by(|a, b| ordered(a.1, b.1, &self.reverse).then(a.0.cmp(&b.0)))
                .map(|pair| pair.0)
                .ok_or("sort run exhausted early")?;
            output.push(self.runs[i].head.take().ok_or("empty sort head")?.1);
            self.runs[i]
                .advance()
                .map_err(|e| format!("sort run I/O: {e}"))?;
        }
        Ok((output, self.runs.len()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn spill_roundtrip_stable_and_checksummed() {
        let mut sorter = SortBuffer::new(vec![true, false], true);
        for i in 0..35_000 {
            sorter
                .push(
                    vec![(i % 7).into(), V::Null],
                    vec![i.into(), V::from("a\nb")],
                )
                .unwrap()
        }
        let (out, runs) = sorter.finish().unwrap();
        assert!(runs > 1);
        assert_eq!(out.len(), 35000);
        let mut expected: Vec<i32> = (0..35_000).collect();
        expected.sort_by_key(|i| std::cmp::Reverse(i % 7));
        for (r, id) in out.iter().zip(expected) {
            assert_eq!(r[0], json!(id));
        }
    }
}
