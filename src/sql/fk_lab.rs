//! Offline FK delete planning. No table is mutated until the complete plan
//! fits the lab budget and all retained rows pass NO ACTION checks.
use super::*;

pub(super) const CASCADE_ROW_LIMIT: usize = 8_192;
const CASCADE_SCAN_LIMIT: usize = 32_768;
pub(super) type DeletePlan = BTreeMap<String, BTreeSet<String>>;

struct Edge<'a> {
    child: &'a str,
    column: &'a str,
    slot: usize,
    cascade: bool,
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
            c.reference.as_ref().is_some_and(|r| r.cascades() && r.target().0 == name)
        })
    })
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
    let mut inbound = BTreeMap::<&str, Vec<Edge<'_>>>::new();
    for (child, table) in &db.tables {
        for (slot, column) in table.cols.iter().enumerate() {
            if let Some(reference) = &column.reference {
                inbound.entry(reference.target().0).or_default().push(Edge {
                    child,
                    column: &column.name,
                    slot,
                    cascade: reference.cascades(),
                });
            }
        }
    }
    let mut planned = DeletePlan::from([(root.to_owned(), roots.clone())]);
    let mut frontier = planned.clone();
    let mut removed = roots.len();
    let mut bytes = 0;
    for key in roots {
        let row = db.table(root)?.rows.get(key).ok_or("lost root delete row")?;
        charge_edit(&mut bytes, row)?;
    }
    while !frontier.is_empty() {
        let mut next = DeletePlan::new();
        for (parent, keys) in &frontier {
            for edge in inbound.get(parent.as_str()).into_iter().flatten().filter(|e| e.cascade) {
                let table = db.table(edge.child)?;
                for (key, row) in &table.rows {
                    charge_scan(&mut inspected)?;
                    let value = row.get(edge.slot).ok_or("bad FK row width")?;
                    if value.is_null() || !keys.contains(&encode(value)) {
                        continue;
                    }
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
                    charge_edit(&mut bytes, row)?;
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
            for (key, row) in &table.rows {
                charge_scan(&mut inspected)?;
                if child_deletes.is_some_and(|set| set.contains(key)) {
                    continue;
                }
                let value = row.get(edge.slot).ok_or("bad FK row width")?;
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
