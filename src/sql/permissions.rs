//! Fail closed over the exact AST consumed by the SQL engine, not a keyword scan.
//! Grants are for direct table references (not schema metadata or row security).
use super::parse::{parse, Expr, Query, Source, Stmt};
use std::collections::BTreeSet;

pub type Tables = BTreeSet<String>;

pub fn allows(sql: &str, write: bool, tables: Option<&Tables>) -> bool {
    let Ok(statement) = parse(sql) else { return false };
    let scope = Scope { tables, ctes: BTreeSet::new() };
    match statement {
        Stmt::Read(q, _) => scope.query(&q),
        Stmt::Insert(t, _, rows) => write && scope.table(&t) &&
            rows.iter().flatten().all(|e| scope.expr(e)),
        Stmt::Update(t, assignments, filter) => write && scope.table(&t) &&
            assignments.iter().all(|(_, e)| scope.expr(e)) && scope.optional(&filter),
        Stmt::Delete(t, filter) => write && scope.table(&t) && scope.optional(&filter),
        Stmt::Create(..) | Stmt::Drop(..) | Stmt::Add(..) | Stmt::Remove(..) => false,
    }
}

#[derive(Clone)]
struct Scope<'a> {
    tables: Option<&'a Tables>,
    ctes: BTreeSet<String>,
}

impl Scope<'_> {
    fn table(&self, name: &str) -> bool {
        self.tables.is_none_or(|t| t.contains(name)) || self.ctes.contains(name)
    }
    fn optional(&self, e: &Option<Expr>) -> bool {
        e.as_ref().is_none_or(|e| self.expr(e))
    }
    fn expr(&self, e: &Expr) -> bool {
        match e {
            Expr::Col(..) | Expr::Star(_) | Expr::Slot(_) | Expr::Lit(_) | Expr::Param(_) => true,
            Expr::Op(_, args) => args.iter().all(|e| self.expr(e)),
            Expr::Agg(_, child) | Expr::Set(child, _) => self.expr(child),
            Expr::Sub(q) => self.query(q),
            Expr::In(child, q) => self.expr(child) && self.query(q),
        }
    }
    fn query(&self, q: &Query) -> bool {
        // Match Reader::execute: each nonrecursive CTE becomes visible *after*
        // checking its definition. A local alias cannot authorize its base table.
        let mut local = self.clone();
        for (alias, child) in &q.ctes {
            if !local.query(child) { return false; }
            local.ctes.insert(alias.clone());
        }
        q.from.iter().all(|from| {
            let source = match &from.source {
                Source::Table(t) => local.table(t),
                Source::Derived(child) => local.query(child),
            };
            source && local.optional(&from.on)
        }) && q.fields.iter().all(|(e, _)| local.expr(e))
            && q.group.iter().all(|e| local.expr(e))
            && q.order.iter().all(|(e, _)| local.expr(e))
            && [&q.filter, &q.having, &q.limit, &q.offset].into_iter().all(|e| local.optional(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delegated_table_scope_includes_nested_access() {
        let grants = Tables::from(["ledger".into()]);
        let allowed = |s: &str| allows(s, true, Some(&grants));
        for sql in [
            "SELECT id FROM ledger",
            "WITH x AS (SELECT id FROM ledger) SELECT id FROM x",
            "UPDATE ledger SET id = 2 WHERE id = 1",
            "INSERT INTO ledger VALUES (1)",
            "DELETE FROM ledger WHERE id = 1",
        ] {
            assert!(allowed(sql), "unexpected denial: {sql}");
        }
        for sql in [
            "SELECT * FROM other",
            "WITH other AS (SELECT id FROM other) SELECT id FROM other",
            "WITH t AS (SELECT id FROM other) SELECT * FROM ledger",
            "SELECT id FROM (SELECT id FROM other) x",
            "SELECT * FROM ledger JOIN other ON ledger.id = other.id",
            "SELECT id FROM ledger WHERE id IN (SELECT id FROM other)",
            "SELECT (SELECT id FROM other) FROM ledger",
            "SELECT id FROM ledger ORDER BY (SELECT id FROM other)",
            "UPDATE other SET id = 1",
            "DELETE FROM other",
            "INSERT INTO other VALUES (1)",
            "/* write */ DROP TABLE ledger",
            "ALTER TABLE ledger ADD COLUMN iid INTEGER",
            "CREATE TABLE another (id INTEGER)",
        ] {
            assert!(parse(sql).is_ok(), "test must exercise a valid AST: {sql}");
            assert!(!allowed(sql), "unexpected grant: {sql}");
        }
    }
}
