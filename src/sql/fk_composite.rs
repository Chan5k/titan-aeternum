//! Bounded offline two-UUID candidate keys and immediate MATCH SIMPLE
//! references. Validate the projected statement outcome before publication.
use super::*;

const VISIT_LIMIT: usize = 32_768;
pub(super) type Pair = [u128; 2];
type Rows = BTreeMap<String, Arc<Row>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub(super) child_second: String,
    pub(super) parent: String,
    pub(super) columns: [String; 2],
}

fn position(cols: &[Column], name: &str) -> R<usize> {
    cols.iter().position(|c| c.name == name).ok_or_else(|| format!("unknown composite UUID column {name}"))
}

pub(super) fn slots(cols: &[Column], first: usize, second: &str, key: bool) -> R<[usize; 2]> {
    let second = position(cols, second)?;
    let pair = [first, second];
    if first == second || pair.iter().any(|&i| cols[i].kind != Kind::Uuid) {
        return Err("composite reference requires two distinct UUID columns".into());
    }
    if key && pair.iter().any(|&i| cols[i].nullable) {
        return Err("composite UUID candidate key requires two NOT NULL columns".into());
    }
    Ok(pair)
}

fn declared_key(cols: &[Column]) -> R<Option<[usize; 2]>> {
    let mut found = None;
    for (i, c) in cols.iter().enumerate() {
        if let Some(Reference::PairKey { uuid_pair_key }) = &c.reference {
            let pair = slots(cols, i, uuid_pair_key, true)?;
            if found.replace(pair).is_some() {
                return Err("only one composite UUID candidate key per table is supported".into());
            }
        }
    }
    Ok(found)
}

pub(super) fn target_slots(parent: &Table, target: &Target) -> R<[usize; 2]> {
    let p = [parent.column(&target.columns[0])?, parent.column(&target.columns[1])?];
    if declared_key(&parent.cols)? != Some(p) {
        return Err("composite UUID foreign key requires the declared ordered candidate key".into());
    }
    Ok(p)
}

pub(super) fn check_definition(db: &Database, name: &str, cols: &[Column]) -> R<()> {
    declared_key(cols)?;
    let mut references = 0;
    for (i, c) in cols.iter().enumerate() {
        if let Some(target) = c.reference.as_ref().and_then(Reference::uuid_pair) {
            references += 1;
            if references > 1 {
                return Err("only one composite UUID reference per table is supported".into());
            }
            slots(cols, i, &target.child_second, false)?;
            if target.parent == name {
                return Err("composite UUID self references are not supported".into());
            }
            target_slots(db.table(&target.parent)?, target)?;
        }
    }
    Ok(())
}

pub(super) fn reject_drop(db: &Database, parent: &str) -> R<()> {
    for (child, t) in &db.tables {
        for c in &t.cols {
            if let Some(target) = c.reference.as_ref().and_then(Reference::uuid_pair) {
                if target.parent == parent {
                    return Err(format!("composite foreign key from {child} references {parent}"));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn pair(row: &[V], slots: [usize; 2]) -> R<Option<Pair>> {
    let a = row.get(slots[0]).ok_or("bad composite UUID row width")?;
    let b = row.get(slots[1]).ok_or("bad composite UUID row width")?;
    // SQL MATCH SIMPLE: any null component bypasses the tuple lookup.
    if a.is_null() || b.is_null() {
        return Ok(None);
    }
    let id = |v: &V| uuid::payload(v).and_then(|s| u128::from_str_radix(s,16).ok())
        .ok_or("composite reference requires canonical UUID cells");
    Ok(Some([id(a)?, id(b)?]))
}

struct Delta<'a> {
    root: &'a str,
    remove: &'a BTreeSet<String>,
    additions: &'a Rows,
    cascade: Option<&'a fk_lab::DeletePlan>,
}

impl Delta<'_> {
    fn changed(&self, name: &str) -> bool {
        (self.root == name && (!self.remove.is_empty() || !self.additions.is_empty()))
            || self.cascade.is_some_and(|p| p.contains_key(name))
    }
    fn removals(&self, name: &str) -> Option<&BTreeSet<String>> {
        if self.root == name {
            Some(self.remove)
        } else {
            self.cascade.and_then(|p| p.get(name))
        }
    }
}

fn visit(
    name: &str, table: &Table, delta: Option<&Delta<'_>>, inspected: &mut usize,
    mut f: impl FnMut(&Row) -> R<()>,
) -> R<()> {
    let removed = delta.and_then(|d| d.removals(name));
    let mut charge = || {
        if *inspected >= VISIT_LIMIT {
            return Err("composite UUID constraint row inspection budget exceeded".to_owned());
        }
        *inspected += 1;
        Ok(())
    };
    for (key, row) in &table.rows {
        charge()?;
        if !removed.is_some_and(|r| r.contains(key)) {
            f(row)?;
        }
    }
    if let Some(d) = delta.filter(|d| d.root == name) {
        for row in d.additions.values() {
            charge()?;
            f(row)?;
        }
    }
    Ok(())
}

fn keyset(
    name: &str, t: &Table, slots: [usize; 2], delta: Option<&Delta<'_>>, inspected: &mut usize,
) -> R<BTreeSet<Pair>> {
    let mut keys = BTreeSet::new();
    visit(name, t, delta, inspected, |r| {
        let v = pair(r, slots)?.ok_or("composite UUID candidate key may not contain NULL")?;
        if !keys.insert(v) {
            return Err(format!("duplicate composite UUID candidate key in {name}"));
        }
        Ok(())
    })?;
    Ok(keys)
}

fn validate(db: &Database, delta: Option<&Delta<'_>>) -> R<()> {
    // A changed compound participant must leave the entire bounded compound
    // postimage reopenable. Applying a budget only to affected tables could
    // allow two disjoint valid changes whose joint cold audit exceeds it.
    if delta.is_some_and(|d| !db.tables.iter().any(|(name, table)| {
        d.changed(name) && table.cols.iter().any(|c| c.reference.as_ref().is_some_and(|r|
            matches!(r, Reference::PairKey { .. }) || r.uuid_pair().is_some()))
    })) {
        return Ok(());
    }
    let mut parents: BTreeMap<&str, BTreeSet<Pair>> = BTreeMap::new();
    let mut inspected = 0;
    for (name, table) in &db.tables {
        if let Some(key) = declared_key(&table.cols)? {
            parents.insert(name, keyset(name, table, key, delta, &mut inspected)?);
        }
    }
    for (child, table) in &db.tables {
        for (i, c) in table.cols.iter().enumerate() {
            let Some(target) = c.reference.as_ref().and_then(Reference::uuid_pair) else {
                continue;
            };
            let parent = target.parent.as_str();
            target_slots(db.table(parent)?, target)?;
            let valid = parents.get(parent).ok_or("missing composite UUID candidate key")?;
            let child_slots = slots(&table.cols, i, &target.child_second, false)?;
            visit(child, table, delta, &mut inspected, |r| {
                if pair(r, child_slots)?.is_some_and(|v| !valid.contains(&v)) {
                    return Err(format!("composite foreign key from {child} references {parent}"));
                }
                Ok(())
            })?;
        }
    }
    Ok(())
}

pub(super) fn check(db: &Database) -> R<()> {
    validate(db, None)
}

pub(super) fn preflight(
    db: &Database, root: &str, remove: &BTreeSet<String>, edits: &Changes,
    cascade: Option<&fk_lab::DeletePlan>,
) -> R<()> {
    validate(db, Some(&Delta {root, remove, additions: &edits.rows, cascade}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separately_valid_pair_tables_share_the_cold_reopen_budget() {
        let mut db=Database::default();
        for name in ["a","b"] {
            run(&mut db,&format!("CREATE TABLE {name} (a UUID NOT NULL,b UUID NOT NULL,UNIQUE(a,b))"),&[]).unwrap();
            let table=Arc::get_mut(db.tables.get_mut(name).unwrap()).unwrap();
            for i in 1..=VISIT_LIMIT/2 {
                let first=json!({"$uuid": "f0000000000000000000000000000000"});
                let second=json!({"$uuid": format!("{i:032x}")});
                table.rows.insert(format!("{i:016x}"),Arc::new(vec![first,second]));
            }
            table.serial=(VISIT_LIMIT/2) as u64;
        }
        db.check().unwrap();
        let before=db.clone();
        let result=run(&mut db,"INSERT INTO b VALUES ($1,$2)",&[
            json!("00000000-0000-0000-0000-000000000000"),json!("ffffffff-ffff-ffff-ffff-ffffffffffff")
        ]);
        assert_eq!(result.unwrap_err(),"composite UUID constraint row inspection budget exceeded");
        assert_eq!(db,before);
        db.check().unwrap();
    }
}
