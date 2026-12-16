//! Independent, bounded serial-history oracle. No engine internals or SQL
//! evaluation are used. A trace describes reads/writes of integer registers,
//! deletions and ordered range observations (including empty ranges).
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub type Registers = BTreeMap<String, i64>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Op {
    Read(String, Option<i64>),
    Write(String, Option<i64>),
    /// [low, high), including observed key identities to catch phantoms.
    Range(String, String, Registers),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tx {
    pub id: String,
    pub start: u64,
    pub finish: u64,
    pub committed: bool,
    pub ops: Vec<Op>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Verdict {
    Serializable {
        order: Vec<String>,
    },
    /// The prefix is a longest consistent partial serialization. Each
    /// eligible next transaction contradicts a recorded observation.
    Violation {
        prefix: Vec<String>,
        mismatches: Vec<String>,
        explored: usize,
    },
    Invalid(String),
    Inconclusive {
        explored: usize,
    },
}

/// Projects a completed history onto all serial schedules consistent with
/// observations. Pass real_time=true to additionally preserve disjoint
/// call intervals. An aborted transaction gets private reads and writes
/// but never publishes a change. Include the observed final state if known.
pub fn verify(
    initial: &Registers,
    history: &[Tx],
    final_state: Option<&Registers>,
    real_time: bool,
    budget: usize,
) -> Verdict {
    if history.len() > 32 {
        return Verdict::Invalid("maximum 32 transactions per check".into());
    }
    let mut ids = BTreeSet::new();
    let mut before = vec![0u64; history.len()];
    for (i, t) in history.iter().enumerate() {
        if t.finish < t.start
            || !ids.insert(&t.id)
            || t.id.is_empty()
            || t.ops.iter().any(|op| matches!(op,Op::Range(a,b,_) if a>b))
        {
            return Verdict::Invalid(format!(
                "invalid interval, ID or range in transaction {:?}",
                t.id
            ));
        }
        if real_time {
            for (j, other) in history.iter().enumerate() {
                if other.finish < t.start {
                    before[i] |= 1u64 << j;
                }
            }
        }
    }
    let mut search = Search {
        history,
        before,
        target: final_state,
        budget,
        explored: 0,
        prefix: vec![],
        mismatches: vec![],
        seen: BTreeSet::new(),
    };
    let mut order = Vec::new();
    match search.walk(initial, 0, &mut order) {
        Ok(true) => Verdict::Serializable { order },
        Ok(false) => Verdict::Violation {
            prefix: search.prefix,
            mismatches: search.mismatches,
            explored: search.explored,
        },
        Err(()) => Verdict::Inconclusive {
            explored: search.explored,
        },
    }
}

fn replay(regs: &Registers, tx: &Tx) -> Result<Registers, String> {
    let mut next = regs.clone();
    for (i, op) in tx.ops.iter().enumerate() {
        match op {
            Op::Read(key, expected) => {
                let actual = next.get(key).copied();
                if actual != *expected {
                    return Err(format!(
                        "{} op {i}: read {key} as {expected:?}; serial value {actual:?}",
                        tx.id
                    ));
                }
            }
            Op::Write(key, Some(v)) => {
                next.insert(key.clone(), *v);
            }
            Op::Write(key, None) => {
                next.remove(key);
            }
            Op::Range(lo, hi, expected) => {
                let actual: Registers = next
                    .range(lo.clone()..hi.clone())
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                if actual != *expected {
                    return Err(format!("{} op {i}: scan [{lo}, {hi}) observed {expected:?}; serial result {actual:?}",tx.id));
                }
            }
        }
    }
    Ok(if tx.committed { next } else { regs.clone() })
}

struct Search<'a> {
    history: &'a [Tx],
    before: Vec<u64>,
    target: Option<&'a Registers>,
    budget: usize,
    explored: usize,
    prefix: Vec<String>,
    mismatches: Vec<String>,
    seen: BTreeSet<(u64, Registers)>,
}

impl Search<'_> {
    fn walk(&mut self, regs: &Registers, done: u64, order: &mut Vec<String>) -> Result<bool, ()> {
        if self.explored >= self.budget {
            return Err(());
        }
        if !self.seen.insert((done, regs.clone())) {
            return Ok(false);
        }
        self.explored += 1;
        let mut errors = vec![];
        if order.len() == self.history.len() {
            match self.target {
                Some(target) if target != regs => errors.push(format!(
                    "final state {target:?} differs from serial result {regs:?}"
                )),
                _ => return Ok(true),
            }
        }
        for i in 0..self.history.len() {
            let bit = 1u64 << i;
            if done & bit != 0 || self.before[i] & !done != 0 {
                continue;
            }
            let tx = &self.history[i];
            match replay(regs, tx) {
                Ok(after) => {
                    order.push(tx.id.clone());
                    if self.walk(&after, done | bit, order)? {
                        return Ok(true);
                    }
                    order.pop();
                }
                Err(e) => errors.push(e),
            }
        }
        if self.mismatches.is_empty() || order.len() > self.prefix.len() {
            self.prefix = order.clone();
            self.mismatches = errors;
        }
        Ok(false)
    }
}
