# Typed known-ID heartbeat: offline binder and PostgreSQL16 comparison

Code `44730820c4ea1259fcaad64554f49dbb41b242aa`; tree `96eec833e20c6feedb545960dfc301be8be9a160`; exact hardened base `84105ecd4a110c1aeefb129c88a0aded80536c0a` (tree `05516643449c71225fb91c79233a2d807a323659`). The fixed example was compiled with the **offline** `convergence-typed-sql-lab` feature, not the serving one-voter feature. It executes native `Engine::apply` and reads its in-process committed image in a newly created disposable directory. No native server, listener, guard admission, worker or application route executed.

## Observed compatibility correction

An inert `fixture_tag UUID NOT NULL` seed column, with canonical value `00000000-0000-4000-8000-000000000022`, activates the actual typed binder. The native old expression `heartbeat_us >= $1 - 30000000` was **executed as a negative control** against an otherwise valid row. The binder refused it because arithmetic takes declared exact decimals in that typed mode; the committed rows did not change. The local state-machine index recorded the failed statement. This is measured in [native stdout](../evidence/convergence/typed-known-id-heartbeat/native.stdout), not a claim inferred from source alone.

The corrected query binds an independently checked lower cutoff:

~~~sql
UPDATE convergence_lease_jobs SET heartbeat_us=$1
WHERE id=$2 AND state='running' AND owner=$3 AND epoch=$4 AND fence=$5
  AND heartbeat_us <= $1 AND heartbeat_us >= $6
~~~

Parameters: signed int64 logical microseconds, known bigint job id, holder text, bigint epoch, fence text, signed int64 cutoff. The smallest valid accepted `as_of_us` tested was `-9223372036824775808`; subtracting exactly 30,000,000µs yields `-9223372036854775808`. At signed maximum, the observed cutoff was `9223372036824775807`. The client/test coordinator computes the cutoff with checked integer arithmetic from the same controlled timestamp; do **not** accept an unconstrained independent cutoff or worker-authoritative time. This proves neither bound integrity across the eventual wire nor a trustworthy real clock.

## Fresh result

All **15 synthetic observations** matched PostgreSQL **16.15**, using the same fixed logical predicate and the exact UUID/BIGINT/TEXT types. Six accepted and eight zero-row decisions executed; one below-range subtraction was refused in the preflight of **both** fixtures and no mutation command was dispatched. The PostgreSQL fixture observes that preflight through a read-only comparison, not a second actual overflow statement. A **separate historical plain BIGINT proof** exercised actual checked overflow in TITAN and PG SQLSTATE 22003; do not confuse that with this typed refusal.

Independent seed rows prove TTL −1µs, exact TTL and TTL +1µs, without one successful heartbeat changing another case's starting deadline. Cases include earlier-than-current time, wrong owner/epoch/fence, queued/terminal state, absent ID, same timestamp, signed extrema, and the untouched sentinel/UUID tag. Applied versus stale describes only locally acknowledged tested outcomes. PostgreSQL final rows and physical schema were read by an independent SQL session. Offline TITAN recreated its Engine handle from local files and matched its entire snapshot and known-ID row family. Neither engine was tested through network loss, lost acknowledgment, retry, primary failover, process crash, or hardened native admission. The Windows scratch uses no real worker data. No timing speed/latency/throughput inference.

Canonical result digest: `a238da9afa4804cc482a215411d5740a7d885ce2bf16ccd560ad3a249448359a`. [Report and raw-file SHA-256 values](../evidence/convergence/typed-known-id-heartbeat/report.json) accompany actual native stdout, PG SQL/observations and independent PG recheck SQL/stdout. The report's example checksum refers only to the tested offline build.

## Reproduce

~~~sh
export CARGO_TARGET_DIR=/tmp/titan-typed-known-id-heartbeat-target
cargo build --locked --offline --jobs 2 --features convergence-typed-sql-lab --example convergence_typed_known_id_heartbeat
mkdir -p evidence/convergence
python3 -B tests/convergence/run_typed_known_id_heartbeat.py \
  --native-bin "$CARGO_TARGET_DIR/debug/examples/convergence_typed_known_id_heartbeat" \
  --evidence-dir evidence/convergence/new-typed-heartbeat-rerun
~~~

Use `--docker docker.exe` if WSL accesses Docker Desktop via its Windows CLI. The reference checks an immutable local image ID, actual PG16 version, no published host ports/host mounts, and a private in-container socket. The TITAN example accepts no paths, SQL or other data from a caller. The PG comparator requires a new evidence directory and refuses overrides/remote Docker endpoints; a failed/uncertain run is not retried automatically.

This is the stronger **proposed** heartbeat guard, not public Bastion's existing token+running-only renewal. It does not qualify candidate queue selection, SKIP LOCKED, claim/reclaim, completion receipt/effects, trusted clocks, deployed owner/fence authorization, or production cutover. The full queue readiness gate remains unresolved.
