//! Content-defined chunking of large immutable transaction images. The WAL
//! still sees just one ordinary atomic batch. Recovery of a committed image
//! never has to replay a chain of patches or follow an obsolete parent.
//!
//! The low bits of a rolling Gear hash determine boundaries; a local insert
//! can resynchronize after a shifted run of identical bytes. SHA-256, not
//! the boundary hash, identifies chunks. Small/Phase I images stay raw.
use super::{invalid, BatchOp, Store, MAX_FRAME};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

const MAGIC: &[u8; 8] = b"TITCHK01";
const HEADER: usize = 48;
const MIN: usize = 8 * 1024;
const MAX: usize = 64 * 1024;
const PREFIX: &[u8] = b"tx/block/1/";
type Id = [u8; 32];

fn key(id: &Id) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX.len() + 32);
    k.extend_from_slice(PREFIX);
    k.extend_from_slice(id);
    k
}

// This deterministic table affects the on-write cut heuristic only. The
// persistent layout includes every chosen chunk ID, not this table.
const GEAR: [u64; 256] = {
    let mut result = [0; 256];
    let mut x = 0x5ca1_ab1e_c0de_1234u64;
    let mut i = 0;
    while i < 256 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        result[i] = x;
        i += 1;
    }
    result
};

fn cut(bytes: &[u8]) -> usize {
    let end = bytes.len().min(MAX);
    if end <= MIN {
        return end;
    }
    let mut h = 0u64;
    for (i, &byte) in bytes[MIN..end].iter().enumerate() {
        h = (h << 1).wrapping_add(GEAR[byte as usize]);
        if h & 0x3fff == 0 {
            return MIN + i + 1;
        }
    }
    end
}

#[derive(Default, Clone)]
pub(crate) struct Blocks(BTreeMap<u64, Arc<Vec<Id>>>);

impl Blocks {
    fn live(&self) -> BTreeSet<Id> {
        self.0
            .values()
            .flat_map(|chunks| chunks.iter().copied())
            .collect()
    }

    /// Build a manifest, staging only new data. The caller publishes this
    /// candidate map only once the storage batch is durable.
    pub(crate) fn stage(
        &mut self,
        version: u64,
        bytes: Vec<u8>,
        digest: Id,
        batch: &mut Vec<BatchOp>,
    ) -> io::Result<Vec<u8>> {
        if bytes.len() <= MAX {
            return Ok(bytes);
        }
        if bytes.len() > MAX_FRAME {
            return Err(invalid("transaction image exceeds storage limit"));
        }
        let mut known = self.live();
        let mut ids = Vec::new();
        let mut manifest = Vec::new();
        manifest.extend_from_slice(MAGIC);
        manifest.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        manifest.extend_from_slice(&digest);
        let mut suffix = &bytes[..];
        while !suffix.is_empty() {
            let (block, rest) = suffix.split_at(cut(suffix));
            let id: Id = Sha256::digest(block).into();
            if known.insert(id) {
                batch.push((key(&id), Some(block.to_vec())));
            }
            manifest.extend_from_slice(&id);
            ids.push(id);
            suffix = rest;
        }
        self.0.insert(version, Arc::new(ids));
        Ok(manifest)
    }

    /// Only remove blocks whose last committed, staged or savepoint reference
    /// disappeared. Deletions travel in the same batch as the replacement.
    pub(crate) fn reclaim(&mut self, prior: &Self, live: &BTreeSet<u64>, batch: &mut Vec<BatchOp>) {
        self.0.retain(|version, _| live.contains(version));
        if prior.0.is_empty() {
            return;
        }
        let kept = self.live();
        for dead in prior.live().difference(&kept) {
            batch.push((key(dead), None));
        }
    }

    pub(crate) fn load(
        &mut self,
        store: &Store,
        version: u64,
        data: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        if !data.starts_with(MAGIC) {
            return Ok(data);
        }
        if data.len() < HEADER || !(data.len() - HEADER).is_multiple_of(32) {
            return Err(invalid("bad transaction image manifest"));
        }
        let length = u64::from_le_bytes(data[8..16].try_into().unwrap());
        let n = (data.len() - HEADER) / 32;
        if length > MAX_FRAME as u64
            || length <= MAX as u64
            || n < (length as usize).div_ceil(MAX)
            || n > (length as usize).div_ceil(MIN)
        {
            return Err(invalid("bad transaction image manifest dimensions"));
        }
        let mut restored = Vec::new();
        let mut ids = Vec::new();
        for raw in data[HEADER..].chunks_exact(32) {
            let id: Id = raw.try_into().unwrap();
            let block = store
                .try_get(&key(&id))?
                .ok_or_else(|| invalid("missing transaction image block"))?;
            if block.is_empty()
                || block.len() > MAX
                || (ids.len() + 1 < n && block.len() < MIN)
                || restored.len() + block.len() > length as usize
                || Sha256::digest(&block)[..] != id
            {
                return Err(invalid("corrupt transaction image block"));
            }
            restored.extend_from_slice(&block);
            ids.push(id);
        }
        if restored.len() != length as usize || Sha256::digest(&restored)[..] != data[16..HEADER] {
            return Err(invalid("transaction image digest mismatch"));
        }
        self.0.insert(version, Arc::new(ids));
        Ok(restored)
    }
}
