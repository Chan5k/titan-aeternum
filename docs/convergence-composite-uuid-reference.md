# Offline experiment: ordered two-column UUID references

This independent branch follows the scoped UUID cascade experiment at
`ba54e06b437fe1112a5ddded1e93636e572cb231`. It is not the one-voter serving
branch. Run it only on synthetic data in a newly created disposable store.

The optional `convergence-uuid-composite-fk-lab` feature depends on the existing
offline typed SQL feature. The bundled server remains a non-serving error stub.
Normal and previous offline builds do not accept these declarations. An example:

```sql
CREATE TABLE p (
    row_id BIGINT PRIMARY KEY, tenant UUID NOT NULL, item UUID NOT NULL,
    UNIQUE (tenant, item)
);
CREATE TABLE c (
    row_id BIGINT PRIMARY KEY, tenant UUID, item UUID,
    FOREIGN KEY (tenant, item) REFERENCES p(tenant, item)
        MATCH SIMPLE ON DELETE NO ACTION
);
```

The two target columns must be distinct UUID columns declared non-null. The
ordered pair is a true candidate key: individual components may repeat, the
pair cannot. The foreign key matches one parent's complete tuple, not
independent membership of each value. Canonical 128-bit UUID equality is checked
per position. With either component null, MATCH SIMPLE skips the tuple lookup
without skipping the remaining column type and nullability checks. Omitting
the reference clauses has the same immediate MATCH SIMPLE / NO ACTION meaning.

One pair candidate key and one pair reference are supported per table,
anchored in the first component's canonical column descriptor. A first
component with an existing reference descriptor cannot also serve as that
anchor. The scalar primary key or internal row ID still addresses physical
rows. Composite primary keys, more or differently ordered columns, nullable
candidate keys, self references, ALTER on typed tables, deferral, MATCH FULL,
composite CASCADE, SET NULL, RESTRICT and explicit ON UPDATE actions are not
supported. Earlier scalar references and cascade actions are unchanged.
If an earlier scalar cascade would change a pair key or referencing table,
the complete final-state closure must pass the immediate pair checks before
any table is modified; this does not add a composite cascade operation.

There is no physical compound index and no point-write qualification. Bounded
constraint scanning examines up to 32,768 row visits across the retained
compound postimage, with earlier rejection if statement staging would exceed
that budget. The selected rows and any existing scalar cascades are staged
before publication. The bounded read-only cold audit validates the same
non-null candidate/nullable-child contract against the recovered logical data.

The on-disk selector remains the existing lab marker path but requires magic
`TITAN-TYPED-OFFLINE-UUID-PAIR-V1`. Its differing magic denies previous
offline v1 binaries before they open the store; the ordinary reviewed build
rejects that marker path. The composite build rejects previous v1 directories,
even empty marked ones. A native composite column descriptor is a disjoint
object shape, not a broadened legacy scalar reference. Do not edit markers,
reuse older stores, or imply these defenses in an earlier build without the
marker guard. No mixed-mode service, production migration, PostgreSQL wire,
PostgreSQL equivalence, or general Bastion DDL support is qualified.

The standalone native test target is `convergence_typed_uuid_pair`. In
addition to the ordinary no-socket tests, its ignored handoff tests create a
real synthetic composite store and read the same private path from binaries
built without the new feature. These are explicit opt-in test fixtures only.
