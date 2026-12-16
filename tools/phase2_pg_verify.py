"""Offline, cross-platform audit of saved PostgreSQL traces. Does not launch Docker."""
import argparse
import collections
import gzip
import hashlib
import json
import statistics
import subprocess
from pathlib import Path
from phase2_pg_diff import ROOT, corpus, sha, compare


def verify(cond, context):
    if not cond:
        raise ValueError(context)


def replay(statements):
    exe = ROOT / "target/release/examples/phase2_pg_sql"
    if not exe.exists():
        exe = exe.with_suffix(".exe")
    body = "".join(json.dumps({"sql": s}) + "\n" for s in statements)
    out = subprocess.run([str(exe)], input=body, capture_output=True,
                         encoding="utf-8", timeout=120, check=True)
    results = [json.loads(line) for line in out.stdout.splitlines()]
    verify(len(results) == len(statements), "native reply count")
    print(f"Native adapter SHA256: {sha(exe)}")
    return results


def read(tag, run_engine):
    name = "phase2-pg-" + tag
    summary = json.loads((ROOT / "evidence" / (name+".json")).read_text(encoding="utf-8"))
    trace = ROOT / "evidence" / (name+".jsonl.gz")
    verify(summary["trace"] == trace.name and sha(trace) == summary["sha256"], "trace SHA256")
    for path in ["tools/phase2_pg_diff.py", "examples/phase2_pg_sql.rs"]:
        verify(sha(ROOT/path) == summary["source_sha256"][path], f"verifier drift: {path}")
    if tag != "baseline":
        for key in ["eval", "parse", "query", "sort"]:
            path = "src/sql/" + key + ".rs"
            verify(sha(ROOT/path) == summary["source_sha256"][path], f"SQL engine drift: {path}")
    seq, oracle = hashlib.sha256(), hashlib.sha256()
    counts, mismatches = collections.Counter(), []
    cases = list(corpus(summary["seed"], summary["random_cases"]))
    native = replay([case[1] for case in cases]) if run_engine and tag != "baseline" else None
    with gzip.open(trace, "rt", encoding="utf-8") as f:
        for i, case in enumerate(cases):
            item = json.loads(next(f))
            verify((item["kind"], item["sql"], item["expected_state"]) == case and item["i"] == i,
                   ("corpus", i))
            seq.update((json.dumps(case) + "\n").encode())
            oracle.update((json.dumps(item["pg"]) + "\n").encode())
            ok = compare(case, item["titan"], item["pg"])
            verify(ok is item["match"], ("incorrect verdict", i))
            if native is not None:
                verify(compare(case, native[i], item["pg"]), ("native replay mismatch", i, case))
            if not ok:
                mismatches.append(item)
            counts[case[0]] += 1
        verify(next(f, None) is None, "extra statements")
    verify(counts == summary["families"] and sum(counts.values()) == summary["statements"], "coverage")
    verify(len(mismatches) == summary["mismatches"] and mismatches[:12] == summary["first_failures"],
           "mismatch count")
    verify(tag == "baseline" or not mismatches, "post-fix differences")
    verify(set(summary["profile"]["cases"]) ==
           {"pk", "reversed_pk", "bounded", "desc_limit", "pk_limit"}, "missing profile")
    for case in summary["profile"]["cases"].values():
        raw = case["raw_ns"]
        verify(len(raw) == 31 and all(type(n) is int and n > 0 for n in raw), "sample count")
        verify(statistics.median(raw)/1000 == case["median_us"], "median")
        verify(sorted(raw)[29]/1000 == case["p95_us"], "p95")
    print(f"{tag}: {sum(counts.values())} verified records, {len(mismatches)} mismatches, corpus {seq.hexdigest()}")
    if native is not None:
        print(f"Additional native SQL replay: {len(native)} responses matched the recorded PostgreSQL oracle.")
    return seq.digest(), oracle.digest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--native", action="store_true", help="Also replay compiled local Rust adapter")
    parser.add_argument("tags", nargs="*")
    args = parser.parse_args()
    tags = args.tags or ["baseline", "fixed"]
    verify(set(tags) <= {"baseline", "fixed", "replay", "extra"}, "unsupported evidence tag")
    verify(not args.native or set(tags) != {"baseline"}, "--native needs a non-baseline trace")
    checks = {tag: read(tag, args.native) for tag in tags}
    if "baseline" in checks and "fixed" in checks:
        verify(checks["baseline"] == checks["fixed"], "baseline/fixed oracle or corpus drift")
        print("Identical baseline and fixed SQL corpus and PostgreSQL replies")

