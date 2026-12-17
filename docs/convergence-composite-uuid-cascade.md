# Offline experiment: acyclic composite UUID DELETE CASCADE

This branch is separate from the sealed immediate-only ordered pair lab at
`e61b8afb67323ab16c97b007b19a5d0c78cb549f`, and from all serving branches.
The new opt-in feature `convergence-uuid-composite-cascade-lab` depends on that
offline pair feature. The bundled server remains a non-serving error stub.

The new statement envelope is a table-level ordered two-column UUID
`FOREIGN KEY` targeting a declared nonnull two-column `UNIQUE` candidate
key. It accepts implicit or explicit MATCH SIMPLE, immediate ON DELETE
CASCADE, and implicit or explicit ON UPDATE NO ACTION. ON UPDATE does not
cascade, even during a normal parent-key SQL UPDATE. Distinct actions may
appear in either order, once each. The prior immediate NO ACTION case is
unchanged. Composite PRIMARY KEY, SET NULL, RESTRICT, deferral, MATCH FULL,
wider or inverted tuples, and ALTER on typed tables are not added.

On DELETE, the existing planner discovers the full finite transitive closure
over a fixed snapshot. A composite dependency maps the actual parent frontier
rows to canonical ordered 128-bit UUID pairs; a child links only to that
complete ordered pair in **one** parent row. Either null child component
bypasses the pair match. Replacing two independent scalar matches with one
exact tuple lookup is required for tenant scoping.

The planner deduplicates selected records by table and storage row key across
scalar and pair edges. Parent tuple extraction shares the planner's existing
32,768 row visit limit; the combined distinct plan remains capped at 8,192
rows and the existing 128 MiB write-delta budget. Final retained scalar
NO ACTION references and the separate bounded full compound postimage audit
must pass before any row/index mutation. A matching top-level DELETE count is
not the number of cascaded rows. Failure may still persist ordinary rejected
transaction metadata through the offline Engine; no partial row/index change
is permitted. Existing full-image persistence, snapshot validation and
savepoint behavior are used, not a new disk format for rows.

If any composite cascade descriptor is present, the complete catalog must
be acyclic, including disconnected no-action-only cycles. This is checked
while building the schema, within cold logical validation, and again before
using a nonempty cascade plan in the offline SQL API. Other catalogs keep
the earlier scalar cascade cycle rule. Mixed scalar+composite converging
paths are supported in this lab; there is still only one outgoing composite
FK per table and one compound candidate key, each anchored as before on its
first descriptor column.

The marker filename is unchanged, with magic
`TITAN-TYPED-OFFLINE-UUID-PAIR-CASCADE-V1`. Previous checked reader modes
must refuse it before recoverable Store open; the new build also refuses an
earlier marked pair directory. Use a fresh synthetic store; do not edit
markers or imply protection in archival binaries without a marker check.
Composite cascade also has a disjoint durable descriptor shape.

The separate six-relation catalog observation establishes SQL design inputs,
not full Bastion compatibility. Some real Sentinel schemas require the
same first column to anchor a scalar reference, a composite candidate key
and a composite reference simultaneously. The lab rejects that shape rather
than dropping a constraint. Other UUID/TEXT composite uniqueness, composite
primary keys and unsupported actions remain blockers. No PostgreSQL execution
or SQLSTATE equivalence, serving, migration, production, replication, general
performance, or hardware power-loss result is asserted.

Native offline checks are in `tests/convergence_typed_uuid_pair_cascade.rs`;
the handoff cases are ignored unless explicitly invoked with an owned
disposable fixture. The inherited NO ACTION and scalar checks are separate.
