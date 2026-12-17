//! Offline FK delete planning. No table is mutated until the complete plan
//! fits the lab budget and all retained rows pass NO ACTION checks.
use super::*;

pub(super) const CASCADE_ROW_LIMIT: usize = 8_192;
const CASCADE_SCAN_LIMIT: usize = 32_768;
pub(super) type DeletePlan = BTreeMap<String, BTreeSet<String>>;

#[derive(Clone, Copy)]
enum JoinSlots {
    Scalar(usize),
    #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
    Pair { child: [usize; 2], parent: [usize; 2] },
}

struct Edge<'a> {
    child: &'a str,
    column: &'a str,
    join: JoinSlots,
    cascade: bool,
}

impl Edge<'_> {
    fn scalar_slot(&self) -> R<usize> {
        match self.join {
            JoinSlots::Scalar(slot) => Ok(slot),
            #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
            JoinSlots::Pair { .. } => Err("expected scalar FK slot".into()),
        }
    }
}

fn charge_cascade_edit(bytes: &mut usize, row: &[V]) -> R<()> {
    charge_edit(bytes, row)?;
    // The base estimate already charges strings/scalars. The combined lab
    // also carries fixed-width tagged values; include their serialized
    // spelling rather than assuming an object is a 32-byte scalar.
    for value in row.iter().filter(|v| v.is_object()) {
        *bytes = bytes.saturating_add(serde_json::to_string(value).map_err(|e| e.to_string())?.len());
    }
    if *bytes > 128 * 1024 * 1024 {
        return Err("write delta exceeds 128 MiB".into());
    }
    Ok(())
}

pub(super) fn charge_scan(total: &mut usize) -> R<()> {
    if *total >= CASCADE_SCAN_LIMIT {
        return Err("FK cascade exceeds the row inspection budget".into());
    }
    *total += 1;
    Ok(())
}

pub(super) fn has_cascade(db: &Database, name: &str) -> bool {
    db.tables.values().any(|table| {
        table.cols.iter().any(|c| {
            c.reference.as_ref().is_some_and(|r| r.cascades() && r.parent() == Some(name))
        })
    })
}

/// Reject any dependency cycle containing at least one cascading reference.
/// The edge direction here is referencing table -> referenced table. Strong
/// connectivity is unchanged when following delete propagation in reverse.
/// A prospective DDL definition is included before any schema publication.
pub(super) fn check_catalog<'a>(
    db: &'a Database,
    replacement: Option<(&'a str, &'a [Column])>,
) -> R<()> {
    let mut definitions: BTreeMap<&str, &[Column]> = db.tables
        .iter()
        .map(|(name, table)| (name.as_str(), table.cols.as_slice()))
        .collect();
    if let Some((name, cols)) = replacement {
        definitions.insert(name, cols);
    }
    if !definitions.values().any(|cols| {
        cols.iter().any(|c| c.reference.as_ref().is_some_and(Reference::cascades))
    }) {
        return Ok(());
    }

    let names: BTreeMap<&str, usize> = definitions.keys().copied().zip(0..).collect();
    let n = names.len();
    let mut edges = vec![Vec::new(); n];
    let mut reverse = vec![Vec::new(); n];
    let mut cascades = Vec::new();
    for (&name, &cols) in &definitions {
        let child = names[name];
        for column in cols {
            if let Some(reference) = &column.reference {
                let Some(target) = reference.parent() else { continue; };
                let parent = *names
                    .get(target).ok_or("unknown parent in FK dependency graph")?;
                edges[child].push(parent);
                reverse[parent].push(child);
                if reference.cascades() {
                    cascades.push((child, parent));
                }
            }
        }
    }

    // Iterative Kosaraju: one visit per vertex/edge on each pass. Avoid
    // deriving the supported cycle boundary from a specific root DELETE.
    let mut order = Vec::with_capacity(n);
    let mut seen = vec![false; n];
    let mut dfs = Vec::new();
    for start in 0..n {
        if seen[start] {
            continue;
        }
        seen[start] = true;
        dfs.push((start, 0));
        while let Some((here, pos)) = dfs.last_mut() {
            if let Some(&next) = edges[*here].get(*pos) {
                *pos += 1;
                if !seen[next] {
                    seen[next] = true;
                    dfs.push((next, 0));
                }
            } else {
                order.push(*here);
                dfs.pop();
            }
        }
    }

    let mut components = vec![n; n];
    let mut walk = Vec::new();
    for start in order.into_iter().rev() {
        if components[start] != n {
            continue;
        }
        components[start] = start;
        walk.push(start);
        while let Some(here) = walk.pop() {
            for &next in &reverse[here] {
                if components[next] == n {
                    components[next] = start;
                    walk.push(next);
                }
            }
        }
    }
    #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
    if definitions.values().any(|cols| cols.iter().any(|c|
        matches!(c.reference.as_ref(), Some(Reference::PairCascade { .. }))))
        && edges.iter().enumerate().any(|(u, e)| e.iter().any(|&v| components[u] == components[v]))
    {
        return Err("composite UUID ON DELETE CASCADE requires an acyclic FK catalog".into());
    }
    if cascades.into_iter().any(|(child, parent)| components[child] == components[parent]) {
        return Err("unsupported FK dependency cycle contains ON DELETE CASCADE".into());
    }
    Ok(())
}

pub(super) fn plan_delete(
    db: &Database,
    root: &str,
    roots: &BTreeSet<String>,
    mut inspected: usize,
) -> R<DeletePlan> {
    if roots.is_empty() {
        return Ok(DeletePlan::new());
    }
    // Also defend direct callers of the offline SQL API that may hold a
    // deserialized catalog which has not passed Engine recovery checks.
    #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
    check_catalog(db, None)?;
    let mut inbound = BTreeMap::<&str, Vec<Edge<'_>>>::new();
    for (child, table) in &db.tables {
        for (slot, column) in table.cols.iter().enumerate() {
            let Some(reference) = &column.reference else { continue; };
            let cascade = reference.cascades();
            let edge = |join| Edge { child, column: &column.name, join, cascade };
            if let Some((parent, _)) = reference.target() {
                inbound.entry(parent).or_default().push(edge(JoinSlots::Scalar(slot)));
            }
            #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
            if let Some(target) = reference.uuid_pair().filter(|_| cascade) {
                let parent = &target.parent;
                let slots = JoinSlots::Pair {
                    child: fk_composite::slots(&table.cols, slot, &target.child_second, false)?,
                    parent: fk_composite::target_slots(db.table(parent)?, target)?,
                };
                inbound.entry(parent).or_default().push(edge(slots));
            }
        }
    }
    let mut planned = DeletePlan::from([(root.to_owned(), roots.clone())]);
    let mut frontier = planned.clone();
    let mut removed = roots.len();
    let mut bytes = 0;
    for key in roots {
        let row = db.table(root)?.rows.get(key).ok_or("lost root delete row")?;
        charge_cascade_edit(&mut bytes, row)?;
    }
    while !frontier.is_empty() {
        let mut next = DeletePlan::new();
        for (parent, keys) in &frontier {
            for edge in inbound.get(parent.as_str()).into_iter().flatten().filter(|e| e.cascade) {
                let table = db.table(edge.child)?;
                #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
                let pair_keys = match edge.join {
                    JoinSlots::Scalar(_) => BTreeSet::new(),
                    JoinSlots::Pair { parent: slots, .. } => {
                        let p = db.table(parent)?;
                        let mut pairs = BTreeSet::new();
                        for key in keys {
                            charge_scan(&mut inspected)?;
                            let r = p.rows.get(key).ok_or("lost composite cascade frontier row")?;
                            let v = fk_composite::pair(r, slots)?.ok_or("NULL on composite cascade parent")?;
                            if !pairs.insert(v) {
                                return Err("duplicate composite UUID cascade parent key".into());
                            }
                        }
                        pairs
                    }
                };
                for (key, row) in &table.rows {
                    charge_scan(&mut inspected)?;
                    let linked = match edge.join {
                        JoinSlots::Scalar(slot) => {
                            let value = row.get(slot).ok_or("bad FK row width")?;
                            !value.is_null() && keys.contains(&encode(value))
                        }
                        #[cfg(feature = "convergence-uuid-composite-cascade-lab")]
                        JoinSlots::Pair { child: slots, .. } =>
                            fk_composite::pair(row, slots)?.is_some_and(|v| pair_keys.contains(&v)),
                    };
                    if !linked { continue; }
                    let entries = planned.entry(edge.child.to_owned()).or_default();
                    if entries.contains(key) {
                        continue;
                    }
                    // Ordinary CREATE-only cascade DDL gives a DAG. Refuse a
                    // malformed catalog that would change the root selection.
                    if edge.child == root {
                        return Err("unsupported cyclic FK cascade".into());
                    }
                    if removed >= CASCADE_ROW_LIMIT {
                        return Err("FK cascade exceeds the row budget".into());
                    }
                    charge_cascade_edit(&mut bytes, row)?;
                    removed += 1;
                    entries.insert(key.clone());
                    next.entry(edge.child.to_owned()).or_default().insert(key.clone());
                }
            }
        }
        frontier = next;
    }

    // A row already in the closure cannot block deletion through its other
    // immediate FK. A retained row always can block it. Never test a partial
    // closure: forks and converging paths need one final-state check.
    for (parent, keys) in &planned {
        for edge in inbound.get(parent.as_str()).into_iter().flatten().filter(|e| !e.cascade) {
            let table = db.table(edge.child)?;
            let child_deletes = planned.get(edge.child);
            let slot = edge.scalar_slot()?;
            for (key, row) in &table.rows {
                charge_scan(&mut inspected)?;
                if child_deletes.is_some_and(|set| set.contains(key)) {
                    continue;
                }
                let value = row.get(slot).ok_or("bad FK row width")?;
                if !value.is_null() && keys.contains(&encode(value)) {
                    return Err(format!("foreign key from {}.{} references {parent}", edge.child, edge.column));
                }
            }
        }
    }
    planned.remove(root);
    Ok(planned)
}

pub(super) fn apply_children(db: &mut Database, planned: DeletePlan) {
    for (name, keys) in planned {
        // The entire plan was validated against this same exclusive catalog.
        let table = Arc::make_mut(db.tables.get_mut(&name).expect("planned FK table left catalog"));
        Changes { serial: table.serial, ..Changes::default() }.apply(table, &keys);
    }
}
