//! Private, short-lived physical read-your-writes overlay. Only a *consumed*
//! Engine may stage frames. Store::apply itself is always fully durable.
use super::{invalid, wal, BatchOp, Store};
use std::collections::BTreeMap;
use std::io;

// Limit bookkeeping as well as payload. A single legal larger operation is
// flushed separately, never split or rejected after its Raft commit.
const MAX_OPS: usize = 8_192;

pub(super) struct Frame {
    ops: Vec<BatchOp>,
    latest: BTreeMap<Vec<u8>, usize>,
    bytes: usize,
    limit: usize,
}

impl Frame {
    fn new(limit: usize) -> Self {
        Self {
            ops: Vec::new(),
            latest: BTreeMap::new(),
            bytes: 4, // one u32 operation count
            limit,
        }
    }

    // Some(None) masks a deleted key, including a result evicted in-group.
    pub(super) fn lookup(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.latest.get(key).map(|&at| &self.ops[at].1)
    }

    // Re-anchoring uses an inventory independent of page placement. Suppress
    // shadowed entries, including tombstones, before checking the live cap.
    pub(super) fn prefix_keys(
        &self,
        store: &Store,
        prefix: &[u8],
        limit: usize,
    ) -> io::Result<Vec<Vec<u8>>> {
        let mut keys = Vec::new();
        let mut push = |key: &[u8]| {
            if keys.len() >= limit {
                return Err(invalid("key inventory exceeds limit"));
            }
            keys.push(key.to_vec());
            Ok(())
        };
        store
            .index
            .visit(prefix, Store::prefix_end(prefix).as_deref(), |k, _| {
                if self.lookup(k).is_none() {
                    push(k)?;
                }
                Ok::<_, io::Error>(())
            })?;
        for (k, &index) in &self.latest {
            if k.starts_with(prefix) && self.ops[index].1.is_some() {
                push(k)?;
            }
        }
        keys.sort_unstable();
        Ok(keys)
    }
}

impl Store {
    pub(crate) fn begin_group(&mut self, limit: usize) -> io::Result<()> {
        self.healthy()?;
        if self.group.is_some() || !(4..=8 << 20).contains(&limit) {
            return Err(invalid("invalid group state or size"));
        }
        self.group = Some(Frame::new(limit));
        Ok(())
    }

    pub(crate) fn stage_or_apply(&mut self, batch: Vec<BatchOp>) -> io::Result<()> {
        let Some(mut frame) = self.group.take() else {
            return self.apply(&batch);
        };
        if batch.is_empty() {
            return Err(invalid("missing physical effects for applied entry"));
        }
        let bytes = wal::payload_size(&batch)?;
        if !frame.ops.is_empty()
            && (frame.bytes + bytes - 4 > frame.limit || frame.ops.len() + batch.len() > MAX_OPS)
        {
            self.apply(&frame.ops)?;
            #[cfg(test)]
            super::phase5_failpoints::at("group.between_frames");
            frame = Frame::new(frame.limit);
        }
        if bytes > frame.limit || batch.len() > MAX_OPS {
            self.apply(&batch)?;
            #[cfg(test)]
            super::phase5_failpoints::at("group.between_frames");
        } else {
            frame.bytes += bytes - 4;
            for op in batch {
                frame.latest.insert(op.0.clone(), frame.ops.len());
                frame.ops.push(op);
            }
        }
        #[cfg(test)]
        super::phase5_failpoints::at("group.staged");
        self.group = Some(frame);
        Ok(())
    }

    pub(crate) fn finish_group(&mut self) -> io::Result<()> {
        let frame = self
            .group
            .take()
            .ok_or_else(|| invalid("no active group"))?;
        self.apply(&frame.ops)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{fs::File, os::fd::OwnedFd};

    #[test]
    fn group_sync_error_poison_never_releases_partial_state() -> io::Result<()> {
        let path = tempfile::tempdir()?;
        let mut store = Store::open(path.path())?;
        let old = (b"key".to_vec(), Some(b"old".to_vec()));
        store.apply(std::slice::from_ref(&old))?;
        store.begin_group(4096)?;
        for v in [b"new", b"end"] {
            store.stage_or_apply(vec![(old.0.clone(), Some(v.to_vec()))])?;
        }
        // Keep the readable end open. Writes succeed, but Linux rejects
        // fsync on a pipe. This tests an actual syscall error, not a crash.
        let (_reader, writer) = io::pipe()?;
        store.log = File::from(OwnedFd::from(writer));
        let error = store.finish_group().unwrap_err();
        assert_eq!(error.raw_os_error(), Some(22), "{error}");
        assert!(store.checkpoint_status().poisoned);
        assert!(store.try_get(&old.0).is_err());
        assert!(store.apply(std::slice::from_ref(&old)).is_err());
        drop(store);
        let reopened = Store::open(path.path())?;
        assert_eq!(reopened.checkpoint_status().sequence, 1);
        assert_eq!(reopened.try_get(&old.0)?, old.1);
        Ok(())
    }
}
