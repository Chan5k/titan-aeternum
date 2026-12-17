//! Raft journal v2. A snapshot file becomes durable before one atomic Store
//! batch publishes its descriptor, term, vote, commit, absolute tail and all
//! corresponding log puts/deletes. Unreferenced files are never replayed.
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use titan::raft::{Snapshot, SnapshotMeta, Stable, MAX_SNAPSHOT_BYTES};
use titan::storage::Store;

const META: &[u8] = b"raft/state/1";

fn key(index: u64) -> Vec<u8> {
    let mut result = b"raft/log/".to_vec();
    result.extend_from_slice(&index.to_be_bytes());
    result
}

fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn legacy() -> u8 {
    1
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    #[serde(default = "legacy")]
    version: u8,
    id: u64,
    members: Vec<u64>,
    term: u64,
    vote: Option<u64>,
    committed: u64,
    // Absolute last log index. v1 had a zero base.
    length: u64,
    #[serde(default)]
    snapshot: Option<SnapshotMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lab_scope: Option<String>,
}

impl Header {
    fn base(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, |s| s.index)
    }
}

pub struct Journal {
    pub store: Store,
    dir: PathBuf,
    header: Header,
    terms: Vec<u64>,
}

fn image_path(dir: &Path, meta: SnapshotMeta) -> PathBuf {
    let digest = meta
        .digest
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    dir.join(format!(
        "snapshot-{}-{}-{digest}.bin",
        meta.index, meta.term
    ))
}

fn read_snapshot(dir: &Path, meta: SnapshotMeta) -> io::Result<Snapshot> {
    if meta.size == 0 || meta.size > MAX_SNAPSHOT_BYTES as u64 {
        return Err(invalid("invalid snapshot size"));
    }
    let file = File::open(image_path(dir, meta))?;
    if file.metadata()?.len() != meta.size {
        return Err(invalid("snapshot length mismatch"));
    }
    let mut data = Vec::with_capacity(meta.size as usize);
    file.take(meta.size + 1).read_to_end(&mut data)?;
    if data.len() as u64 != meta.size {
        return Err(invalid("short or oversized snapshot"));
    }
    let image = Snapshot {
        term: meta.term,
        index: meta.index,
        digest: meta.digest,
        data: Arc::new(data),
    };
    image.validate().map_err(invalid)?;
    Ok(image)
}

fn stage(dir: &Path, image: &Snapshot) -> io::Result<()> {
    image.validate().map_err(invalid)?;
    let path = image_path(dir, image.meta());
    if path.try_exists()? {
        // A previous attempt may have crashed after rename but before the
        // WAL transaction. Do not rely on the filename alone.
        read_snapshot(dir, image.meta())?;
    } else {
        let tmp = path.with_extension(format!("{:016x}.next", rand::random::<u64>()));
        let mut file = File::create_new(&tmp)?;
        file.write_all(&image.data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(tmp, path)?;
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}

impl Journal {
    pub fn open(path: &Path, id: u64, members: &[u64]) -> io::Result<(Self, Stable)> {
        let mut store = Store::open(path)?;
        let dir = path.canonicalize()?;
        let header: Header = match store.try_get(META)? {
            Some(data) => serde_json::from_slice(&data)?,
            None => {
                if store.stats().keys != 0 {
                    return Err(invalid("nonempty Raft store without metadata"));
                }
                let h = Header {
                    version: 2,
                    id,
                    members: members.to_vec(),
                    term: 0,
                    vote: None,
                    committed: 0,
                    length: 0,
                    snapshot: None,
                    lab_scope: None,
                };
                store.apply(&[(META.to_vec(), Some(serde_json::to_vec(&h)?))])?;
                h
            }
        };
        if header.id != id || header.members != members {
            return Err(invalid(
                "data directory belongs to another node or voter set",
            ));
        }
        let base = header.base();
        if header.lab_scope.is_some() || !matches!(header.version, 1 | 2)
            || (header.version == 1 && header.snapshot.is_some())
            || base > header.committed
            || header.committed > header.length
            || header.length == u64::MAX
            || header.length - base + 1 != store.stats().keys as u64
        {
            return Err(invalid("invalid Raft journal version, bounds or key count"));
        }
        let mut stable = Stable {
            current_term: header.term,
            voted_for: header.vote,
            commit_index: header.committed,
            log: vec![],
            snapshot: header
                .snapshot
                .map(|m| read_snapshot(&dir, m))
                .transpose()?,
        };
        for i in base + 1..=header.length {
            let bytes = store
                .try_get(&key(i))?
                .ok_or_else(|| invalid("missing durable log entry"))?;
            stable.log.push(serde_json::from_slice(&bytes)?);
        }
        stable.validate(members).map_err(invalid)?;
        let terms = stable.log.iter().map(|e| e.term).collect();
        Ok((
            Self {
                store,
                dir,
                header,
                terms,
            },
            stable,
        ))
    }

    pub(super) fn committed_index(&self) -> u64 {
        self.header.committed
    }

    pub fn persist(&mut self, stable: &Stable) -> io::Result<()> {
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        if let Some(scope) = &self.header.lab_scope {
            Self::validate_lab(stable, scope)?;
        }
        let old = &self.header;
        let old_base = old.base();
        let base = stable.base_index();
        let last = base
            .checked_add(stable.log.len() as u64)
            .ok_or_else(|| invalid("log overflow"))?;
        let meta = stable.snapshot.as_ref().map(Snapshot::meta);
        if base < old_base
            || base > stable.commit_index
            || last == u64::MAX
            || (base == old_base && meta != old.snapshot)
            || stable.current_term < old.term
            || stable.current_term == u64::MAX
            || (stable.current_term == old.term
                && old.vote.is_some()
                && old.vote != stable.voted_for)
            || stable
                .voted_for
                .is_some_and(|id| !old.members.contains(&id) || stable.current_term == 0)
            || stable.commit_index < old.committed
            || stable.commit_index > last
        {
            return Err(invalid(
                "refusing to regress durable state or change a vote in the same term",
            ));
        }
        let advanced = base > old_base;
        let retired = (base - old_base).min(self.terms.len() as u64) as usize;
        let old_suffix = &self.terms[retired..];
        let log = &stable.log;
        let same_boundary = !advanced
            || (base <= old.length && stable.term_at(base) == Some(self.terms[retired - 1]));
        if advanced && base <= old.committed && !same_boundary {
            return Err(invalid("refusing to replace committed boundary"));
        }
        // A common (index,term) identifies all earlier entries under Raft
        // log matching. For ordinary appends, only the previous tail and
        // newly appended terms need to be inspected.
        let mut keep = if same_boundary {
            log.len().min(old_suffix.len())
        } else {
            0
        };
        while keep > 0 && old_suffix[keep - 1] != log[keep - 1].term {
            keep -= 1;
        }
        if base + (keep as u64) < old.committed {
            return Err(invalid("refusing to replace committed entries"));
        }
        let mut term = stable
            .term_at(base + keep as u64)
            .ok_or_else(|| invalid("missing boundary term"))?;
        if term > stable.current_term {
            return Err(invalid("impossible boundary term"));
        }
        let mut batch = Vec::new();
        for (i, entry) in log.iter().enumerate().skip(keep) {
            if entry.term == 0 || entry.term < term || entry.term > stable.current_term {
                return Err(invalid("invalid log term sequence"));
            }
            term = entry.term;
            batch.push((key(base + i as u64 + 1), Some(serde_json::to_vec(entry)?)));
        }
        for i in old_base + 1..=base.min(old.length) {
            batch.push((key(i), None));
        }
        for i in last + 1..=old.length {
            batch.push((key(i), None));
        }
        let header = Header {
            version: old.version.max(2),
            term: stable.current_term,
            vote: stable.voted_for,
            length: last,
            committed: stable.commit_index,
            snapshot: meta,
            ..old.clone()
        };
        batch.push((META.to_vec(), Some(serde_json::to_vec(&header)?)));
        if advanced {
            stage(
                &self.dir,
                stable
                    .snapshot
                    .as_ref()
                    .ok_or_else(|| invalid("missing snapshot"))?,
            )?;
        }
        self.store.apply(&batch)?;
        // Only after the new descriptor and log changes are durable may
        // the previously referenced image be reclaimed.
        if advanced {
            if let Some(previous) = old.snapshot {
                if let Err(e) = fs::remove_file(image_path(&self.dir, previous)) {
                    eprintln!("Raft snapshot retirement deferred: {e}");
                }
            }
        }
        self.header = header;
        self.terms.drain(..retired);
        self.terms.truncate(keep);
        self.terms.extend(log[keep..].iter().map(|e| e.term));
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use titan::raft::Entry;
    #[test]
    fn suffix_recovery_and_directory_identity() {
        let dir = tempfile::tempdir().unwrap();
        let voters = &[1, 2, 3];
        let (mut j, mut s) = Journal::open(dir.path(), 1, voters).unwrap();
        s.current_term = 1;
        s.log = (1..=4)
            .map(|i| Entry {
                term: 1,
                command: json!(i),
            })
            .collect();
        s.commit_index = 1;
        j.persist(&s).unwrap();
        s.current_term = 2;
        s.voted_for = Some(2);
        s.log.truncate(1);
        s.log.push(Entry {
            term: 2,
            command: json!("winner"),
        });
        s.commit_index = 2;
        j.persist(&s).unwrap();
        assert!(j.store.try_get(&key(3)).unwrap().is_none());
        drop(j);
        let (mut j, recovered) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(s, recovered);
        s.commit_index = 1;
        assert!(j.persist(&s).is_err());
        drop(j);
        assert!(Journal::open(dir.path(), 2, voters).is_err());
        assert!(Journal::open(dir.path(), 1, &[1, 2]).is_err());
    }

    #[test]
    fn stable_vote_cannot_change_or_disappear_within_one_term() {
        let dir = tempfile::tempdir().unwrap();
        let voters = &[1, 2, 3];
        let (mut j, mut s) = Journal::open(dir.path(), 1, voters).unwrap();
        s.current_term = 1;
        s.voted_for = Some(1);
        j.persist(&s).unwrap();
        for vote in [Some(2), None] {
            s.voted_for = vote;
            assert!(j.persist(&s).is_err());
        }
        drop(j);
        let (_, disk) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(disk.voted_for, Some(1));
    }

    #[test]
    fn upgrades_legacy_header_preserves_suffix_and_rejects_bad_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let voters = &[1, 2, 3];
        let (mut j, mut stable) = Journal::open(dir.path(), 1, voters).unwrap();
        stable.current_term = 3;
        stable.voted_for = Some(1);
        stable.log = (1..=5)
            .map(|i| Entry {
                term: 3,
                command: json!(i),
            })
            .collect();
        stable.commit_index = 4;
        j.persist(&stable).unwrap();
        // Recreate a genuine legacy header, with no synthetic v2 fields.
        let v1 = json!({"id":1,"members":[1,2,3],"term":3,"vote":1,"committed":4,"length":5});
        j.store
            .apply(&[(META.to_vec(), Some(serde_json::to_vec(&v1).unwrap()))])
            .unwrap();
        drop(j);
        let (j, recovered) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(stable, recovered);
        let mut n = titan::raft::Raft::new(1, voters.to_vec(), recovered, 7);
        n.compact(2, vec![7; 128 * 1024]).unwrap();
        let image = n.stable.snapshot.as_ref().unwrap();
        stage(&j.dir, image).unwrap();
        drop(j);
        // Crash before descriptor publication: the prior image must win.
        let (mut j, recovered) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(stable, recovered);
        j.persist(&n.stable).unwrap();
        assert_eq!(j.header.version, 2);
        let previous = image_path(&j.dir, image.meta());
        assert!(j.store.try_get(&key(1)).unwrap().is_none());
        assert!(j.store.try_get(&key(2)).unwrap().is_none());
        assert!(j.store.try_get(&key(3)).unwrap().is_some());
        // Stage another image before descriptor commit. A restart MUST
        // still reference the first compacted state, not the newest file.
        let first = n.stable.clone();
        n.compact(4, vec![8; 128 * 1024]).unwrap();
        stage(&j.dir, n.stable.snapshot.as_ref().unwrap()).unwrap();
        assert!(previous.exists());
        drop(j);
        let (mut j, recovered) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(first, recovered);
        j.persist(&n.stable).unwrap();
        assert!(!previous.exists());
        j.store.checkpoint().unwrap();
        drop(j);
        let (mut j, recovered) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(n.stable, recovered);
        assert_eq!(recovered.entry(5).unwrap().command, json!(5));
        assert!(j.persist(&first).is_err());
        let path = image_path(&j.dir, recovered.snapshot.unwrap().meta());
        drop(j);
        let mut bytes = fs::read(&path).unwrap();
        bytes[39] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(Journal::open(dir.path(), 1, voters).is_err());
        fs::remove_file(path).unwrap();
        assert!(Journal::open(dir.path(), 1, voters).is_err());
    }

    #[test]
    fn incoming_snapshot_beyond_tail_does_not_allocate_or_fill_a_log_gap() {
        let dir = tempfile::tempdir().unwrap();
        let voters = &[1];
        let (mut j, mut local) = Journal::open(dir.path(), 1, voters).unwrap();
        local.current_term = 1;
        local.log = vec![Entry {
            term: 1,
            command: json!(1),
        }];
        j.persist(&local).unwrap();
        let mut leader = titan::raft::Raft::new(1, voters.to_vec(), local, 7);
        for _ in 0..20 {
            leader.tick();
        }
        for i in 0..1024 {
            leader.propose(json!(i)).unwrap();
        }
        leader.compact(1025, vec![1, 2, 3]).unwrap();
        j.persist(&leader.stable).unwrap();
        assert_eq!(j.store.stats().keys, 2);
        assert!(j.store.try_get(&key(1)).unwrap().is_none());
        assert!(j.store.try_get(&key(1026)).unwrap().is_some());
        drop(j);
        let (_, s) = Journal::open(dir.path(), 1, voters).unwrap();
        assert_eq!(s, leader.stable);
    }
}
#[cfg(feature = "convergence-typed-one-voter-lab")]
impl Journal {
    pub(crate) fn preflight_lab(probe: &titan::storage::LabProbe, scope: &str) -> io::Result<Stable> {
        Self::read_lab(
            probe.get(META).ok_or_else(|| invalid("typed lab native Journal header is missing"))?,
            probe.len(),
            |k| Ok(probe.get(k).map(<[u8]>::to_vec)),
            scope,
        ).map(|(_, stable)| stable)
    }

    fn read_lab(
        bytes: &[u8],
        keys: usize,
        mut load: impl FnMut(&[u8]) -> io::Result<Option<Vec<u8>>>,
        scope: &str,
    ) -> io::Result<(Header, Stable)> {
        let header: Header = serde_json::from_slice(bytes)?;
        if header.version != 3 || header.id != 1 || header.members != [1] ||
            header.lab_scope.as_deref() != Some(scope) || header.snapshot.is_some() ||
            header.length > crate::typed_lab::protocol::MAX_ENTRIES as u64 ||
            header.committed != header.length || keys != header.length as usize + 1 ||
            serde_json::to_vec(&header)? != bytes
        {
            return Err(invalid("typed lab native Journal header scope or bounds mismatch"));
        }
        let mut stable = Stable {
            current_term: header.term,
            voted_for: header.vote,
            commit_index: header.committed,
            log: Vec::new(),
            snapshot: None,
        };
        for index in 1..=header.length {
            let item = load(&key(index))?.ok_or_else(|| invalid("typed lab Journal entry missing"))?;
            let entry = serde_json::from_slice(&item)?;
            if serde_json::to_vec(&entry)? != item {
                return Err(invalid("noncanonical typed lab Journal entry"));
            }
            stable.log.push(entry);
        }
        Self::validate_lab(&stable, scope)?;
        Ok((header, stable))
    }

    pub(crate) fn open_lab(dir: &Path, scope: &str, init: bool) -> io::Result<(Self, Stable)> {
        let mut store = Store::open(dir)?;
        if init {
            if store.stats().keys != 0 {
                return Err(invalid("typed lab Journal initialization requires fresh physical storage"));
            }
            let h = Header {
                version: 3, id: 1, members: vec![1], term: 0, vote: None,
                committed: 0, length: 0, snapshot: None, lab_scope: Some(scope.into()),
            };
            store.apply(&[(META.to_vec(), Some(serde_json::to_vec(&h)?))])?;
        }
        let bytes = store.try_get(META)?.ok_or_else(|| invalid("typed lab native Journal header is missing"))?;
        let (header, stable) = Self::read_lab(&bytes, store.stats().keys, |k| store.try_get(k), scope)?;
        let terms = stable.log.iter().map(|e| e.term).collect();
        Ok((Self { store, dir: dir.canonicalize()?, header, terms }, stable))
    }

    fn validate_lab(stable: &Stable, scope: &str) -> io::Result<()> {
        stable.validate(&[1]).map_err(invalid)?;
        if stable.snapshot.is_some() || stable.log.len() > crate::typed_lab::protocol::MAX_ENTRIES ||
            stable.commit_index != stable.log.len() as u64
        {
            return Err(invalid("typed lab prohibits snapshots and uncommitted suffixes"));
        }
        let mut term: u64 = 0;
        for entry in &stable.log {
            if entry.term != term {
                if term.checked_add(1) != Some(entry.term) || !entry.command.is_null() {
                    return Err(invalid("typed lab Journal term must start with an endogenous election no-op"));
                }
                term = entry.term;
            } else {
                if entry.command.is_null() {
                    return Err(invalid("typed lab Journal unexpected election no-op"));
                }
                crate::typed_lab::protocol::open_entry(&entry.command, scope)?;
            }
        }
        if stable.current_term != term || stable.voted_for != (term > 0).then_some(1) {
            return Err(invalid("typed lab Journal term or voter does not match local elections"));
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "convergence-typed-one-voter-lab"))]
mod typed_format_tests {
    use super::*;

    #[test]
    fn current_ordinary_journal_refuses_even_empty_typed_header() {
        let temp = tempfile::tempdir().unwrap();
        let lab = Journal::open_lab(temp.path(), "synthetic-typed-header", true).unwrap();
        assert_eq!(lab.1.commit_index, 0);
        drop(lab);
        let error = Journal::open(temp.path(), 1, &[1]).err().expect("typed header must not become an ordinary log");
        assert!(error.to_string().contains("invalid Raft journal version"));
    }
}
