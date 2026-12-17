# BLACKOUT 5-voter diagnostics supplement

This directory is intentionally separate from the source, evidence branch, and datastore. The wrapper does not change the TITAN runtime, driver, SQL, ports/configuration, timers, readiness or strict steady-leader gates. It does not start anything until explicitly invoked by the operator.

From WSL, with the original driver and original argument values:

    python3 '/mnt/d/TITAN Blackout Diagnostics/raft_capture.py' \
        --driver '/mnt/d/TITAN ASCENSION Review/tools/ascension/blackout/raft/soak_raft.py' \
        -- \
        --source-root /path/to/original-source \
        --binary /path/to/original-release-binary \
        --out /fresh/private/output \
        --voters 5 --seconds <original-seconds> --seed <original-seed>

Use the reviewed binary and exact driver by hash, the same isolated fixture and existing workload settings, and a fresh output directory. Original flags must remain to the right of the standalone "--". Optional "--status-timeout SECONDS" must appear to its left: default 1.0, minimum 0.1, maximum 3.0. No second parallel campaign against the same source resource budget.

Outputs:

- "events.jsonl.gz" is the original driver trace. Failed results remain failed and the process propagates the original exception; a diagnostic file is not a success marker.
- "diagnostic-lifecycle.jsonl" is produced after the original disposal and before teardown of the temporary directory. It records allowlisted native startup, role, checkpoint and snapshot events with numeric term, commit frontier and wall timestamp. Role leader ID and checkpoint action are extracted only from known formats, never copied as freeform text. It reads at most the last 128 MiB of each log and records the starting offset. Lines are grouped by voter, not globally ordered. Disposal is still owned by the original driver.
- On a failure only, "diagnostic-last-status.jsonl" contains bounded parallel one-shot queries to the existing loopback fixture before disposal. The numeric counters, roles, maintenance state and transport counters are sanitized by explicit allowlists. Reads may come from distinct instants after the failure; timestamps are local monotonic, whereas log timestamps are native wall time. Timeouts/absent voters are observations, not proof of failure mode.

Diagnostic outputs never retain environment values, process arguments, private endpoints, the ephemeral credentials, arbitrary native details, SQL, data rows, or raw responses. The underlying driver's synthetic application trace is unchanged. Record the original experiment and the wrapper hash along with the outputs. Do not mix the supplemental RPCs into load metrics. Lifecycle details and post-failure counters are not an election-cause trace, do not prove a heartbeat or an fsync stall, and cannot prove that acknowledgments survived leadership change. No further tests were performed in building this draft beyond static parsing; validate the sidecars after execution.
