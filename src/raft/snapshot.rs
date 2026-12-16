//! Snapshot transfer under the same persist-before-emit contract as append.
//! The caller owns the state machine and may compact only a durable image
//! taken at exactly the specified committed and applied index.
use super::{Actions, Raft, Rpc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub const MAX_SNAPSHOT_BYTES: usize = 512 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub index: u64,
    pub term: u64,
    pub digest: [u8; 32],
    pub data: Arc<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotMeta {
    pub index: u64,
    pub term: u64,
    pub digest: [u8; 32],
    pub size: u64,
}

fn checksum(index: u64, term: u64, bytes: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"TITAN/RaftSnapshot/v1\0")
        .chain_update(index.to_be_bytes())
        .chain_update(term.to_be_bytes())
        .chain_update((bytes.len() as u64).to_be_bytes())
        .chain_update(bytes)
        .finalize()
        .into()
}

impl Snapshot {
    pub fn meta(&self) -> SnapshotMeta {
        SnapshotMeta {
            index: self.index,
            term: self.term,
            digest: self.digest,
            size: self.data.len() as u64,
        }
    }
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.index == 0
            || self.index == u64::MAX
            || self.term == 0
            || self.term == u64::MAX
            || self.data.is_empty()
            || self.data.len() > MAX_SNAPSHOT_BYTES
        {
            return Err("invalid snapshot boundary or length");
        }
        if checksum(self.index, self.term, &self.data) != self.digest {
            return Err("snapshot checksum mismatch");
        }
        Ok(())
    }
}

impl SnapshotMeta {
    pub(super) fn valid_chunk(&self, term: u64, offset: u64, bytes: &[u8]) -> bool {
        self.index > 0
            && self.index < u64::MAX
            && self.term > 0
            && self.term <= term
            && self.size <= MAX_SNAPSHOT_BYTES as u64
            && offset < self.size
            && offset % (CHUNK as u64) == 0
            && bytes.len() as u64 == (self.size - offset).min(CHUNK as u64)
    }
}

pub(super) struct Staging {
    meta: SnapshotMeta,
    buffer: Vec<u8>,
}

impl Raft {
    /// Returns an error without changing Raft if the boundary or length is
    /// invalid. The caller must persist the resulting dirty state before use.
    pub fn compact(&mut self, index: u64, data: Vec<u8>) -> Result<(), &'static str> {
        if index <= self.stable.base_index() || index > self.stable.commit_index {
            return Err("snapshot boundary must advance within committed prefix");
        }
        if data.is_empty() || data.len() > MAX_SNAPSHOT_BYTES {
            return Err("snapshot too large or empty");
        }
        let term = self
            .stable
            .term_at(index)
            .ok_or("missing snapshot boundary")?;
        let image = Snapshot {
            index,
            term,
            digest: checksum(index, term, &data),
            data: Arc::new(data),
        };
        self.replace_snapshot(image);
        Ok(())
    }

    fn replace_snapshot(&mut self, image: Snapshot) {
        let base = self.stable.base_index();
        if self.stable.term_at(image.index) == Some(image.term) {
            // Same log entry by Raft log matching. Retain the suffix even
            // if it contains uncommitted entries; later append verifies it.
            self.stable.log.drain(..(image.index - base) as usize);
        } else {
            // Incoming images only replace *beyond* the local commit fence.
            self.stable.log.clear();
        }
        self.stable.commit_index = self.stable.commit_index.max(image.index);
        self.stable.snapshot = Some(image);
        self.dirty = true;
        self.offsets.clear();
        self.receiving = None;
    }

    pub(super) fn snapshot_packet(&self, peer: u64) -> Rpc {
        let image = self
            .stable
            .snapshot
            .as_ref()
            .expect("missing compacted prefix");
        let offset = self.offsets.get(&peer).copied().unwrap_or(0);
        let start = offset as usize;
        let end = (start + CHUNK).min(image.data.len());
        Rpc::InstallSnapshot {
            term: self.stable.current_term,
            header: image.meta(),
            offset,
            bytes: image.data[start..end].to_vec(),
        }
    }

    pub(super) fn receive_snapshot(
        &mut self,
        term: u64,
        header: SnapshotMeta,
        offset: u64,
        bytes: Vec<u8>,
    ) -> Rpc {
        let current = self.stable.current_term;
        let ack = |next, installed| Rpc::SnapshotAck {
            term: current,
            index: header.index,
            digest: header.digest,
            offset,
            next,
            installed,
        };
        if term != current {
            return ack(0, false);
        }
        if header.index <= self.stable.commit_index {
            // Delayed retransmission (including lost final ACK). Never
            // install a stale image; no state-machine rollback is possible.
            let known = header.index < self.stable.base_index()
                || self.stable.term_at(header.index) == Some(header.term);
            return if known {
                ack(header.size, true)
            } else {
                ack(0, false)
            };
        }
        if self
            .stable
            .term_at(self.stable.commit_index)
            .is_some_and(|t| t > header.term)
        {
            return ack(0, false);
        }
        if self.receiving.as_ref().is_none_or(|r| r.meta != header) {
            if offset != 0
                || self
                    .receiving
                    .as_ref()
                    .is_some_and(|r| r.meta.index > header.index)
            {
                return ack(0, false);
            }
            self.receiving = Some(Staging {
                meta: header,
                buffer: Vec::new(),
            });
        }
        let staged = self.receiving.as_mut().expect("staging initialized");
        let expected = staged.buffer.len() as u64;
        if offset != expected {
            return ack(expected, false);
        }
        if staged.buffer.try_reserve(bytes.len()).is_err() {
            self.receiving = None;
            return ack(0, false);
        }
        staged.buffer.extend_from_slice(&bytes);
        let next = staged.buffer.len() as u64;
        if next < header.size {
            return ack(next, false);
        }
        let staged = self.receiving.take().expect("complete staging buffer");
        let image = Snapshot {
            index: header.index,
            term: header.term,
            digest: header.digest,
            data: Arc::new(staged.buffer),
        };
        if image.validate().is_err() {
            return ack(0, false);
        }
        self.replace_snapshot(image);
        // As with every step result, do not send before persistence.
        ack(next, true)
    }

    pub(super) fn snapshot_ack(
        &mut self,
        peer: u64,
        index: u64,
        digest: [u8; 32],
        offset: u64,
        next: u64,
        installed: bool,
    ) -> Actions {
        let Some(image) = &self.stable.snapshot else {
            return vec![];
        };
        let size = image.data.len() as u64;
        if image.index != index
            || image.digest != digest
            || self.next_index[&peer] > index
            || self.offsets.get(&peer).copied().unwrap_or(0) != offset
        {
            return vec![];
        }
        if installed {
            if next != size {
                return vec![];
            }
            return self.accept_reply(peer, index, true, index);
        }
        if next >= size || next % (CHUNK as u64) != 0 || next == offset {
            return vec![];
        }
        self.responsive.insert(peer);
        self.offsets.insert(peer, next);
        if self.pull_replication {
            return vec![];
        }
        // Restart from 0 on resumed follower after crash or checksum error;
        // the next heartbeat retries even if that rejection was itself lost.
        vec![(peer, self.packet(peer))]
    }
}
