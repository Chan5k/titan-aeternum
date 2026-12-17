//! Dedicated native transaction selector for the one-voter typed lab.
use super::*;
use crate::storage::LabProbe;

const SELECTOR: &[u8] = b"tx/state/typed-one-voter-v1";
const FORMAT: &str = "titan/typed-one-voter-engine/v1";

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

pub(crate) fn preflight(probe: &LabProbe, scope: &str) -> io::Result<u64> {
    let state = check(&probe.prefix(b"tx/state/")?, scope)?;
    Ok(state.applied)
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
        if encode(&candidate).map_err(|why| why.to_string())?.len() > 256 * 1024 {
            return Err("typed lab logical image exceeds 256 KiB".into());
        }
        Ok(())
    }
}

type RLab<T> = Result<T, String>;
