//! Independent register-history checker. It receives no Raft state or log
//! indices. Each write uses a globally unique, nonzero value (its operation
//! id). Reads and writes may overlap. Unanswered calls are ambiguous:
//! incomplete reads are omitted; an incomplete write is retained iff read.
//!
//! In any valid sequential execution, a write and every read of its value
//! make one contiguous cluster. A write must precede all its reads. Between
//! clusters, any operation that completes before another starts forces the
//! entire first cluster before the second. An acyclic graph of these ordering
//! constraints is sufficient: emit clusters topologically, each writer first,
//! followed by reads in response order. The initial write of 0 comes first.

use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug)]
pub enum Call {
    Put(u64),
    Get,
}

#[derive(Clone, Copy, Debug)]
pub struct Operation {
    pub call: Call,
    pub start: u64,
    /// End sequence number and return value; Put echoes its unique value.
    pub response: Option<(u64, u64)>,
}

struct Cluster {
    earliest_end: u64,
    latest_start: u64,
    writer: Option<u64>,
    first_read_end: Option<u64>,
}

pub fn check(history: impl IntoIterator<Item = Operation>) -> Result<(), String> {
    let mut groups = BTreeMap::new();
    groups.insert(
        0,
        Cluster {
            earliest_end: 0,
            latest_start: 0,
            writer: Some(0),
            first_read_end: None,
        },
    );
    for op in history {
        if op.start == 0 || op.response.is_some_and(|(end, _)| end <= op.start) {
            return Err(format!("invalid response interval: {op:?}"));
        }
        let value = match op.call {
            Call::Put(v) => {
                if v == 0 || op.response.is_some_and(|(_, result)| result != v) {
                    return Err(format!("invalid put: {op:?}"));
                }
                v
            }
            Call::Get => match op.response {
                None => continue,
                Some((_, value)) => value,
            },
        };
        let group = groups.entry(value).or_insert(Cluster {
            earliest_end: u64::MAX,
            latest_start: 0,
            writer: None,
            first_read_end: None,
        });
        let finish = op.response.map_or(u64::MAX, |(t, _)| t);
        group.earliest_end = group.earliest_end.min(finish);
        group.latest_start = group.latest_start.max(op.start);
        match op.call {
            Call::Put(_) => {
                if group.writer.replace(op.start).is_some() {
                    return Err(format!("non-unique write value {value}"));
                }
            }
            Call::Get => {
                group.first_read_end =
                    Some(group.first_read_end.map_or(finish, |prev| prev.min(finish)));
            }
        }
    }
    groups.retain(|_, g| g.earliest_end != u64::MAX);
    for (value, g) in &groups {
        let start = g
            .writer
            .ok_or_else(|| format!("read of nonexistent write {value}"))?;
        if g.first_read_end.is_some_and(|end| end <= start) {
            return Err(format!(
                "read of future value {value} before writer invoked at {start}"
            ));
        }
    }
    let vertices: Vec<_> = groups.into_iter().collect();
    let mut incoming = vec![0; vertices.len()];
    let mut edges = vec![vec![]; vertices.len()];
    for (a, (_, u)) in vertices.iter().enumerate() {
        for (b, (_, v)) in vertices.iter().enumerate() {
            if a != b && u.earliest_end < v.latest_start {
                edges[a].push(b);
                incoming[b] += 1;
            }
        }
    }
    let mut ready: Vec<usize> = (0..vertices.len()).filter(|&i| incoming[i] == 0).collect();
    while let Some(u) = ready.pop() {
        for &v in &edges[u] {
            incoming[v] -= 1;
            if incoming[v] == 0 {
                ready.push(v);
            }
        }
    }
    let cycle: Vec<_> = vertices
        .iter()
        .enumerate()
        .filter_map(|(i, (key, _))| (incoming[i] > 0).then_some(*key))
        .collect();
    if cycle.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "register real-time precedence cycle; blocked value clusters: {cycle:?}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn put(value: u64, start: u64, end: Option<u64>) -> Operation {
        Operation {
            call: Call::Put(value),
            start,
            response: end.map(|e| (e, value)),
        }
    }
    fn get(value: u64, start: u64, end: u64) -> Operation {
        Operation {
            call: Call::Get,
            start,
            response: Some((end, value)),
        }
    }

    #[test]
    fn rejects_future_reads_stale_reads_and_reappearing_values() {
        assert!(check([get(5, 1, 2), put(5, 3, None)]).is_err());
        assert!(check([put(2, 1, Some(2)), get(0, 3, 4)]).is_err());
        assert!(check([get(77, 1, 3)]).is_err());
        assert!(check([
            put(1, 1, None),
            put(2, 2, None),
            get(1, 3, 4),
            get(2, 5, 6),
            get(1, 7, 8)
        ])
        .is_err());
    }

    #[test]
    fn overlapping_operations_and_a_visible_incomplete_write_are_allowed() {
        check([
            put(1, 1, Some(9)),
            put(2, 2, None),
            get(1, 3, 5),
            get(2, 6, 7),
            put(3, 8, None),
        ])
        .unwrap();
    }

    // A second, brute-force oracle for tiny complete histories. Swap start /
    // finish permutations and all three possible read values; this oracle
    // knows only the sequential specification, not the cluster algorithm.
    fn brute(ops: &[Operation], used: u32, value: u64) -> bool {
        if used.count_ones() as usize == ops.len() {
            return true;
        }
        for (i, op) in ops.iter().enumerate() {
            if used & (1 << i) != 0
                || ops
                    .iter()
                    .enumerate()
                    .any(|(j, other)| used & (1 << j) == 0 && other.response.unwrap().0 < op.start)
            {
                continue;
            }
            let next = match op.call {
                Call::Put(v) => v,
                Call::Get if op.response.unwrap().1 == value => value,
                _ => continue,
            };
            if brute(ops, used | (1 << i), next) {
                return true;
            }
        }
        false
    }

    #[test]
    fn cluster_checker_agrees_with_a_sequential_spec_on_small_histories() {
        let mut rng = super::super::super::Rng(701);
        for _ in 0..2048 {
            let mut times = [1, 2, 3, 4, 5, 6, 7, 8];
            for i in 1..8 {
                times.swap(i, rng.next() as usize % (i + 1));
            }
            for p in times.chunks_exact_mut(2) {
                p.sort_unstable();
            }
            for a in 0..=2 {
                for b in 0..=2 {
                    let ops = [
                        put(1, times[0], Some(times[1])),
                        put(2, times[2], Some(times[3])),
                        get(a, times[4], times[5]),
                        get(b, times[6], times[7]),
                    ];
                    assert_eq!(check(ops).is_ok(), brute(&ops, 0, 0), "{ops:?}");
                }
            }
        }
    }
}
