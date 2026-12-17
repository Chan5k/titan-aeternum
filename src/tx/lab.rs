//! Dedicated native transaction selector for the one-voter typed lab.
use super::*;
use crate::{raft::Stable, storage::LabProbe, typed_lab::protocol};

const SELECTOR: &[u8] = b"tx/state/typed-one-voter-v1";
const FORMAT: &str = "titan/typed-one-voter-engine/v1";
const MAX_IMAGE: usize = 256 * 1024;
const MAX_SELECTOR: usize = 32 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: String,
    scope: String,
    state: State,
}

pub(super) fn record(scope: &str, state: &State) -> io::Result<Vec<u8>> {
    encode(&Marker {
        format: FORMAT.into(),
        scope: scope.into(),
        state: state.clone(),
    })
}

fn check(records: &[crate::storage::Record], scope: &str) -> io::Result<State> {
    let [(key, bytes)] = records else {
        return Err(bad("typed lab requires exactly one native Engine selector"));
    };
    if key != SELECTOR {
        return Err(bad("typed lab Engine selector is absent or incompatible"));
    }
    check_marker(bytes, scope)
}

fn check_marker(bytes: &[u8], scope: &str) -> io::Result<State> {
    if bytes.len() > MAX_SELECTOR {
        return Err(bad("typed lab Engine selector exceeds the admission bound"));
    }
    let marker: Marker = decode(bytes)?;
    if marker.format != FORMAT || marker.scope != scope || encode(&marker)? != *bytes {
        return Err(bad("typed lab Engine selector format or scope mismatch"));
    }
    let s = marker.state;
    s.check()?;
    if s.guarded_format || !s.active.is_empty() || !s.receipts.is_empty() {
        return Err(bad("typed lab Engine contains unsupported sessions or receipts"));
    }
    Ok(s)
}

fn image_bytes(db: &Database) -> io::Result<Vec<u8>> {
    let bytes = encode(db)?;
    if bytes.len() > MAX_IMAGE {
        return Err(bad("typed lab logical image exceeds 256 KiB"));
    }
    Ok(bytes)
}

// Reproduce the unique visible physical key/value inventory using the same
// selector and content-addressed image writer, not a second disk decoder.
// Historical WAL records are not visible live keys: obsolete images/blocks
// have disappeared by the selected fence. There is no overlay or receipt.
fn exact_inventory(probe: &LabProbe, scope: &str, state: &State, db: &Database) -> io::Result<()> {
    let mut batch = vec![(SELECTOR.to_vec(), Some(record(scope, state)?))];
    if state.head != 0 {
        db.check().map_err(bad)?;
        let bytes = image_bytes(db)?;
        let digest = Sha256::digest(&bytes).into();
        let data = Blocks::default().stage(state.head, bytes, digest, &mut batch)?;
        batch.push((image_key(state.head), Some(data)));
    }
    if batch.iter().any(|(key, value)| probe.get(key) != value.as_deref()) {
        return Err(bad("typed lab Engine image or state disagrees with the committed Journal prefix"));
    }
    // The writer namespaces are disjoint and Blocks::stage deduplicates
    // chunks. Exact value matches plus exact count close every other prefix.
    if probe.len() != batch.len() {
        return Err(bad("typed lab Engine contains an extra logical key"));
    }
    Ok(())
}

pub(crate) fn preflight(probe: &LabProbe, scope: &str, stable: &Stable) -> io::Result<u64> {
    let observed = check_marker(probe.get(SELECTOR)
        .ok_or_else(|| bad("typed lab Engine selector is absent or incompatible"))?, scope)?;
    // Journal parsed and authenticated all entries before this point. Keep
    // the local bound and prohibit snapshot/index offsets in this reader too.
    if stable.snapshot.is_some() || stable.log.len() > protocol::MAX_ENTRIES
        || stable.commit_index != stable.log.len() as u64
        || observed.applied > stable.commit_index
    {
        return Err(bad("typed lab Engine recovery cursor disagrees with the bounded Journal"));
    }
    let mut expected = State::default();
    let mut images = Images::from([(0, Arc::new(Database::default()))]);
    if observed.applied == 0 {
        exact_inventory(probe, scope, &expected, &images[&0])?;
    }
    for (offset, e) in stable.log.iter().enumerate() {
        let index = offset as u64 + 1;
        let command = if e.command.is_null() { Value::Null } else { protocol::open_entry(&e.command, scope)? };
        // Same deterministic native transition as ordinary Engine::apply's
        // full-image, untagged path. Only an authenticated election no-op is
        // null: it advances applied, not head/version/counters for a write.
        // Every durable SQL command was supposed to pass the preview. Errors
        // are never admitted as outcomes here, even beyond an Engine lag.
        expected.applied = index;
        expected.expire();
        expected.execute(&command, &mut images)
            .map_err(|why| bad(format!("typed lab committed Journal command {index} is invalid: {why}")))?;
        expected.check()?;
        let head = expected.head;
        images.retain(|version, _| *version == head);
        let db = images.get(&head).ok_or_else(|| bad("typed lab replay lost its committed image"))?;
        if !command.is_null() {
            image_bytes(db)?;
        }
        if index == observed.applied {
            exact_inventory(probe, scope, &expected, db)?;
        }
    }
    Ok(observed.applied)
}

pub(super) fn boot(store: &mut Store, scope: &str, init: bool) -> io::Result<State> {
    if init {
        if store.stats().keys != 0 {
            return Err(bad("typed lab Engine initialization requires fresh physical storage"));
        }
        let state = State::default();
        store.apply(&[(SELECTOR.to_vec(), Some(record(scope, &state)?))])?;
        Ok(state)
    } else {
        check(&store.prefix(b"tx/state/")?, scope)
    }
}

pub(super) fn push(scope: &str, state: &State, batch: &mut Batch) -> io::Result<()> {
    batch.push((SELECTOR.to_vec(), Some(record(scope, state)?)));
    Ok(())
}

impl Engine {
    pub(crate) fn open_lab(dir: impl AsRef<Path>, scope: String, init: bool) -> io::Result<Self> {
        Self::open_mode(dir, EngineMode::Lab { scope, init })
    }

    /// The caller serializes proposals and READ barriers. A mutation ruling
    /// is reproduced by Engine.apply from the stably committed log; this
    /// detached preview is used only to reject invalid/oversized lab commands
    /// before touching the Journal, not to fabricate an acknowledged write.
    pub(crate) fn check_lab_write(&self, sql: &str, params: &[Value]) -> RLab<()> {
        if !self.is_lab() {
            return Err("typed lab Engine required".into());
        }
        let mut candidate = self.images[&self.state.head].as_ref().clone();
        crate::sql::run(&mut candidate, sql, params)?;
        image_bytes(&candidate).map_err(|why| why.to_string())?;
        Ok(())
    }
}

type RLab<T> = Result<T, String>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::Entry;
    use std::{fs, path::Path};

    const SCOPE: &str = "synthetic-typed-causal-audit";
    const SCHEMA: &str = "CREATE TABLE wallet (id BIGINT PRIMARY KEY, bal NUMERIC(38,12), memo TEXT)";

    fn sql(text: &str, values: Value) -> Value {
        json!({"type":"sql","sql":text,"params":values})
    }

    fn envelope(c: &Value) -> Value {
        if c.is_null() {
            Value::Null
        } else {
            json!({"format":"titan/typed-one-voter/log/v1","scope":SCOPE,"command":c})
        }
    }

    fn journal(commands: &[Value]) -> Stable {
        Stable {
            current_term: 1, voted_for: Some(1), snapshot: None,
            commit_index: commands.len() as u64,
            log: commands.iter().map(|c| Entry {term: 1, command: envelope(c)}).collect(),
        }
    }

    fn disk(dir: &Path) -> Vec<Vec<u8>> {
        ["titan.meta", "titan.wal"].iter().map(|name| fs::read(dir.join(name)).unwrap()).collect()
    }

    fn audit(dir: &Path, j: &Stable) -> io::Result<u64> {
        let before = disk(dir);
        let probe = LabProbe::inspect(fs::File::open(dir.join("titan.meta"))?, fs::File::open(dir.join("titan.wal"))?)?;
        let answer = preflight(&probe, SCOPE, j);
        assert_eq!(disk(dir), before);
        answer
    }

    fn write(engine: &mut Engine, index: usize, cmd: &Value) {
        engine.apply(index as u64, cmd).unwrap().unwrap();
    }

    #[test]
    fn typed_durable_causal_replay_accepts_every_actual_prefix_and_election_noop() {
        let d = tempfile::tempdir().unwrap();
        let create = sql(SCHEMA, json!([]));
        let insert = sql("INSERT INTO wallet VALUES (1,DECIMAL('9007199254740993.000000000001'),'before')",json!([]));
        let update = sql("UPDATE wallet SET bal=bal-DECIMAL('0.000000000002'), memo='after' WHERE id=1",json!([]));
        let commands = vec![Value::Null, create, insert, Value::Null, update];
        let mut j = journal(&commands);
        j.log[3].term = 2;
        j.log[4].term = 2;
        j.current_term = 2;
        let mut engine = Engine::open_lab(d.path(), SCOPE.to_owned(), true).unwrap();
        assert_eq!(audit(d.path(), &j).unwrap(), 0, "valid complete Journal with an empty Engine");
        for (i, c) in commands.iter().enumerate() {
            write(&mut engine, i+1, c);
            assert_eq!(audit(d.path(), &j).unwrap(), i as u64 + 1);
        }
        let result=engine.read_committed(&sql("SELECT bal,memo FROM wallet WHERE id=1", json!([]))).unwrap();
        assert_eq!(result["rows"],json!([["9007199254740992.999999999999","after"]]));
    }

    #[test]
    fn typed_durable_causal_replay_rejects_bad_suffix_before_mutating_a_legit_lagged_engine() {
        let d = tempfile::tempdir().unwrap();
        let create = sql(SCHEMA, json!([]));
        let commands = [Value::Null, create, sql("INSERT INTO wallet VALUES (1,1,'bad')",json!([]))];
        let mut engine = Engine::open_lab(d.path(), SCOPE.to_owned(), true).unwrap();
        write(&mut engine, 1, &commands[0]);
        write(&mut engine, 2, &commands[1]);
        let error = audit(d.path(), &journal(&commands)).unwrap_err();
        assert!(error.to_string().contains("committed Journal command 3 is invalid"),"{error}");
        assert_eq!(engine.applied_index(), 2);
    }

    #[test]
    fn typed_durable_causal_replay_rejects_valid_but_different_image_and_orphan_inventory() {
        let d = tempfile::tempdir().unwrap();
        let create = sql(SCHEMA, json!([]));
        let original = sql("INSERT INTO wallet VALUES (1,DECIMAL('-2.000000000001'),'expected')",json!([]));
        let alternate = sql("INSERT INTO wallet VALUES (1,DECIMAL('-2.000000000002'),'unexpected')",json!([]));
        let commands = [Value::Null,create,original];
        let mut engine = Engine::open_lab(d.path(), SCOPE.to_owned(), true).unwrap();
        write(&mut engine, 1, &commands[0]);
        write(&mut engine, 2, &commands[1]);
        write(&mut engine, 3, &alternate);
        let j = journal(&commands);
        let error = audit(d.path(), &j).unwrap_err();
        assert!(error.to_string().contains("disagrees with the committed Journal prefix"),"{error}");
        assert_eq!(audit(d.path(), &journal(&[Value::Null,commands[1].clone(),alternate])).unwrap(), 3);
        drop(engine);

        let fresh = tempfile::tempdir().unwrap();
        let e = Engine::open_lab(fresh.path(),SCOPE.to_owned(),true).unwrap();
        drop(e);
        Store::open(fresh.path()).unwrap()
            .apply(&[(b"other-lab-data".to_vec(),Some(b"orphan".to_vec()))]).unwrap();
        let error = audit(fresh.path(), &journal(&[])).unwrap_err();
        assert!(error.to_string().contains("extra logical key"),"{error}");
    }

    #[test]
    fn typed_durable_causal_replay_requires_actual_selected_chunk_and_no_orphan_block() {
        let d = tempfile::tempdir().unwrap();
        let mut commands = vec![Value::Null, sql(SCHEMA,json!([]))];
        for i in 1..=34 {
            commands.push(sql("INSERT INTO wallet VALUES ($1,DECIMAL($2),$3)",
                json!([i,format!("-{i}.000000000001"),"m".repeat(2200)])));
        }
        let mut engine = Engine::open_lab(d.path(), SCOPE.to_owned(), true).unwrap();
        for (i,c) in commands.iter().enumerate() { write(&mut engine,i+1,c); }
        let j=journal(&commands);
        assert_eq!(audit(d.path(), &j).unwrap(),commands.len() as u64);
        drop(engine);
        let mut store=Store::open(d.path()).unwrap();
        let image=store.try_get(&image_key(commands.len() as u64)).unwrap().unwrap();
        assert_eq!(&image[..8],b"TITCHK01");
        let (key,original)=store.prefix(b"tx/block/1/").unwrap().into_iter().next().unwrap();
        let mut bad_block=original.clone();
        bad_block[0]^=1;
        store.apply(&[(key.clone(),Some(bad_block))]).unwrap();
        let error=audit(d.path(),&j).unwrap_err();
        assert!(error.to_string().contains("disagrees with the committed Journal prefix"),"{error}");
        store.apply(&[(key,Some(original))]).unwrap();
        let orphan=[b"tx/block/1/".as_slice(),&[0;32]].concat();
        store.apply(&[(orphan,Some(b"orphan block".to_vec()))]).unwrap();
        let error=audit(d.path(),&j).unwrap_err();
        assert!(error.to_string().contains("extra logical key"),"{error}");
    }

    #[test]
    fn typed_engine_committed_read_sorts_exact_values_in_memory_above_normal_spill_threshold() {
        let d=tempfile::tempdir().unwrap();
        let mut engine=Engine::open_lab(d.path(),SCOPE.to_owned(),true).unwrap();
        write(&mut engine,1,&sql(SCHEMA,json!([])));
        for i in 1..=30 {
            let cmd=sql("INSERT INTO wallet VALUES ($1,DECIMAL($2),$3)",
                json!([i,format!("-{i}.000000000001"),"r".repeat(2200)]));
            engine.check_lab_write(cmd["sql"].as_str().unwrap(),cmd["params"].as_array().unwrap()).unwrap();
            write(&mut engine,i+1,&cmd);
        }
        let cols=(0..68).map(|i|format!("memo AS m{i}")).collect::<Vec<_>>().join(",");
        let select=format!("SELECT id, bal, {cols} FROM wallet ORDER BY bal ASC");
        assert!(68*30*2200 > 4*1024*1024,"must cross the ordinary external-sort threshold");
        let out=engine.read_committed(&sql(&select,json!([]))).unwrap();
        let rows=out["rows"].as_array().unwrap();
        assert_eq!(rows.len(),30);
        assert_eq!(rows[0][0], 30);
        assert_eq!(rows[0][1], "-30.000000000001");
        assert_eq!(rows[29][0],1);
        assert_eq!(rows[29][69].as_str().unwrap().len(),2200);
        let plan=out["plan"].as_array().unwrap();
        assert!(plan.iter().any(|p|p["operator"]=="Sort"),"{plan:?}");
        assert!(plan.iter().all(|p|p["operator"]!="External Merge Sort"),"{plan:?}");
    }
}
