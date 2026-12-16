# Reproduction
Verify extracted bytes: sha256sum -c MANIFEST.sha256 (Bash). Check saved evidence offline, from root:
- python -B evidence/phase5-baseline-check.py
- python -B tools/phase5_failpoints.py
- python -B tools/phase5_replicated_witness.py --verify evidence/phase5_replicated_points.jsonl
- python -B tests/phase4_baseline_audit.py

See docs/PHASE-V.md and audit/COMPLETION-AUDIT.md. Use fresh private WSL/ext4 data only for live fault tests. Do not run chaos against shared or production data. Different compiler output requires a fresh proof, not a copied digest. Audit generator inputs are the Windows working tree and the original Phase I evidence; for regeneration elsewhere adapt the old path to extracted history/phase1.
