#!/usr/bin/env python3
"""Check a raw VELOCITY trial; never pair failed, mixed-scope or unmatched runs."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path

from velocity_native_bench import BATCH, READ, SCHEMA, WRITE, check, summarize, construction, dist


def timing(row):
    ns = [row[f+"_ns"] for f in ("start", "encoded", "connected", "sent", "received", "ack")]
    check(all(type(t) is int and t > 0 for t in ns) and ns == sorted(ns)
          and row["ack_latency_ns"] == ns[-1]-ns[0] > 0
          and row["sent_B"] > 0 and row["received_B"] > 0, "invalid RPC timing or traffic")


def one(group, event):
    check(len(group[event]) == 1, f"expected one {event}")
    return group[event][0]


def actor_stats(mode, probes, jobs, cps, index):
    generated = mode != "legacy-sync"
    for probe in probes:
        s = probe["status"]
        check(s["worker_count"] == int(mode == "background")
              and s["generations_enabled"] is generated
              and not s["poisoned"] and s["limits"]["threshold_bytes"] == 0
              and s["limits"]["max_debt_bytes"] == 0
              and not any(s[k] for k in ("refused", "failed", "cancelled", "stale", "admission_refusals")),
              "wrong actor configuration, failure or admission refusal")
    last = probes[-1]["status"]
    check(last["state"] == "idle" and last["active_id"] is None
          and last["retirement_count"] == 0 and last["reserved_bytes"] == 0
          and last["retired"] == last["captures"] == (len(jobs) if generated else 0),
          "unfinished or missing captures")
    cuts = []
    for cp, job in zip(cps, jobs, strict=True):
        expected_index = index + cp["after_pair"]
        expected_sequence = probes[0]["status"]["sequence"] + cp["after_pair"]
        check(job["failure"] is None
              and job["complete_ns"]-job["capture_start_ns"] == job["checkpoint_ns"]
              and job["capture_applied_index"] == expected_index
              and job["checkpoint_sequence"] == expected_sequence,
              "failed checkpoint, invalid envelope or mismatched checkpoint cut")
        cuts.append(dict(applied=job["capture_applied_index"], sequence=job["checkpoint_sequence"],
                         prepublish_applied=job["prepublish_applied_index"],
                         durable_sequence=job["durable_sequence"],
                         phase_ns={field: job.get(field) for field in (
                             "capture_ns", "build_ns", "publish_ns", "runtime_swap_ns", "retire_ns",
                             "destruction_ns", "cleanup_ns", "checkpoint_ns")}))
        if generated:
            stages = [job[k] for k in ("capture_start_ns", "build_start_ns", "build_end_ns",
                                      "publish_start_ns", "publish_end_ns", "retire_start_ns",
                                      "retire_end_ns", "complete_ns")]
            check(stages == sorted(stages) and 0 <= job["runtime_swap_ns"] <= job["publish_ns"]
                  and all(job[k+"_end_ns"] - job[k+"_start_ns"] == job[k+"_ns"]
                          for k in ("build", "publish", "retire"))
                  and job["capture_sequence"] == job["checkpoint_sequence"]
                  and job["retained_suffix_frames"] == job["durable_sequence"]-job["checkpoint_sequence"]
                  and job["prepublish_applied_index"] >= job["capture_applied_index"]
                  and job["retirement_bytes"] <= job["reserved_bytes"] <= last["limits"]["retire_bytes"],
                  "inconsistent checkpoint timing, suffix, or retirement")
            if job.get("destruction_ns") is not None:
                check(job["destruction_ns"]+job["cleanup_ns"] <= job["retire_ns"],
                      "destruction and cleanup exceed retirement")
        else:
            check(job["build_ns"] is None and job["publish_ns"] is None
                  and job["retire_ns"] is None, "unobserved legacy subphase reported")
    return dict(cuts=cuts, pre_debt_B=probes[0]["status"]["debt_bytes"], final_debt_B=last["debt_bytes"],
                peak_retirement_charge_B=last["peak_retirement_bytes"],
                suffix_frames=[job["retained_suffix_frames"] for job in jobs],
                suffix_B=[job["retained_suffix_bytes"] for job in jobs])


def verify(data):
    events = defaultdict(list)
    for row in data:
        events[row["event"]].append(row)
    start, ready, result = [one(events, k) for k in ("start", "ready", "verified")]
    check(data[0] is start and data[-1] is result and set(events) <= {
        "start", "elected", "seed_batch", "frontier", "ready", "sample", "checkpoint_rpc",
        "usage", "resource_endpoints", "replay", "verified", "actor_probe"}, "unknown or failed run")
    check(start["format_version"] in (1, 2) and start["schema"] == SCHEMA and start["mutation"] == WRITE
          and start["read"] == READ and start["seed_batch"] == BATCH, "different protocol")
    n, pairs, term, index = start["rows"], start["pairs"], ready["term"], ready["index"]
    election = one(events, "elected")
    check(ready["leader"] == election["leader"] and term == election["term"]
          and index == election["index"] + len(events["seed_batch"]) + 2,
          "schema, seed or warmup frontier mismatch")
    check([(s["rows_through"], s["index"]) for s in events["seed_batch"]]
          == [(min(n, k+BATCH), election["index"]+2+i) for i, k in enumerate(range(0, n, BATCH))],
          "fixture mismatch")
    samples, cps, probes = events["sample"], events["checkpoint_rpc"], events["actor_probe"]
    summary = result["summary"]
    begin, end, drain = (summary[k] for k in ("start_ns", "foreground_end_ns", "drain_end_ns"))
    check(len(samples) == pairs*2 and result["stable_measured_term"] == term
          and begin < end <= drain, "incomplete measurement")
    counts, previous = Counter({n-1: 1}), begin
    for pos, row in enumerate(samples):
        timing(row)
        pair = 1+pos//2
        k = (499729*pair+1234) % n
        if pos % 2:
            check(row["kind"] == "read" and row["read_path"] == "quorum", "wrong read")
        else:
            check(row["kind"] == "write" and row["affected"] == 1, "wrong write")
            counts[k] += 1
        check(row["term"] == term and row["index"] == index+pair and row["pair"] == pair
              and row["key"] == k and row["amount"] == 10000+counts[k]
              and previous <= row["start_ns"] < row["ack_ns"] <= end, "wrong sample or chronology")
        previous = row["ack_ns"]
    check([c["after_pair"] for c in cps] == start["checkpoint_after"], "wrong trigger positions")
    for cp in cps:
        timing(cp)
        trigger = cp["after_pair"]*2
        check(0 < trigger < len(samples) and samples[trigger-1]["ack_ns"] <= cp["start_ns"]
              and cp["sent_ns"] <= samples[trigger]["start_ns"] and cp["ack_ns"] <= drain,
              "trigger outside expected bracket")
    expected = summarize(samples, cps, begin, end, drain)
    actor = None
    if start["mode"] == "full":
        check(not probes and all(index+cp["after_pair"] <= cp["index"] <= index+pairs for cp in cps),
              "unexpected full-checkpoint evidence")
    else:
        check(start["mode"] in ("background", "generation-sync", "legacy-sync")
              and len(probes) >= 6, "missing or unknown engine mode")
        seen = {}
        for probe in probes:
            timing(probe)
            s = probe["status"]
            check(s["mode"] == start["mode"] and s["term"] == term and s["role"] == "leader"
                  and s["leader_id"] == ready["leader"] and s["commit_index"] == s["applied_index"],
                  "inconsistent actor status")
            if s["state"] == "idle" and s["last"]:
                job = s["last"]
                key = job["id"]
                check(key not in seen or seen[key] == job, "non-immutable finished job")
                seen[key] = job
        check(list(seen) == [cp["id"] for cp in cps] and probes[-1]["status"]["published"] == len(cps),
              "missing completed job")
        actor = actor_stats(start["mode"], probes, list(seen.values()), cps, index)
        expected["actor"] = construction(samples, probes, list(seen.values()))
    check(summary == expected, "incorrect timing or throughput summary")
    replay = one(events, "replay")
    observed = replay["observed"]
    check(result["pre_kill"] == index+pairs and result["touched_keys"] == len(counts)
          and result["reopened"] == replay["index"] > result["pre_kill"]
          and replay["reply_index"] == replay["index"]+1 == observed["index"]
          and replay["retained"] == replay["replay"] and observed["read_path"] == "quorum"
          and observed["result"]["rows"] == [[n,10000*n+pairs+1]], "restart/retry mismatch")
    fronts = events["frontier"]
    check([r["stage"] for r in fronts] == ["warm", "after", "restart"], "missing frontier")
    for batch, target in zip(fronts, [index, index+pairs, replay["reply_index"]], strict=True):
        group = batch["voters"]
        check([v["voter"] for v in group] == [1, 2, 3] and sum(v["role"] == "leader" for v in group) == 1
              and len({(v["data_sha256"], v["deduplicated"], v["leader"], v["term"]) for v in group}) == 1,
              "missing or inconsistent voter")
        for v in group:
            check(v["index"] == target and (v["role"] == "leader") == (v["voter"] == v["leader"]),
                  "voter frontier mismatch")
            if batch["stage"] != "restart":
                p = v["local_apply"]
                check(v["term"] == term and v["leader"] == ready["leader"] and p["index"] == target
                      and p["incremental"] is True and not p["logical_image_bytes"]
                      and p["incremental_payload_bytes"] > 0, "not V3 or unstable term")
            else:
                check(v["term"] == observed["term"] > term and v["deduplicated"] ==
                      fronts[1]["voters"][0]["deduplicated"]+1, "no retained retry")
            if batch["stage"] != "warm":
                check(v["data_sha256"] == result["digest"] and len(result["digest"]) == 64,
                      "recovery mismatch")
    resource = one(events, "resource_endpoints")
    before, after = resource["before"], resource["after"]
    dt = (after["at_ns"]-before["at_ns"])/1e9
    check(before["at_ns"] <= begin and after["at_ns"] >= drain and dt > 0, "resource boundary")
    usage = events["usage"]
    check(len(usage) >= 2 and usage[0]["at_ns"] <= begin and usage[-1]["at_ns"] >= drain,
          "missing resource samples")
    perf = []
    for i, (pre, post) in enumerate(zip(before["voters"], after["voters"], strict=True)):
        check(pre["voter"] == post["voter"] == i+1, "resource voter")
        ticks = sum(post[k]-pre[k] for k in ("user_ticks", "system_ticks"))
        cpu = ticks / (start["host"]["clock_ticks_s"]*dt)
        net = {k: fronts[1]["voters"][i]["metrics"][k]-fronts[0]["voters"][i]["metrics"][k]
               for k in ("rx_bytes", "tx_bytes", "rpc_failures")}
        phases = {}
        for stage, snap in fronts[1]["voters"][i]["metrics"]["timing_phases"].items():
            baseline = fronts[0]["voters"][i]["metrics"]["timing_phases"][stage]
            span = {k: snap[k]-baseline[k] for k in ("calls", "total_ns")}
            check(min(span.values()) >= 0, "counter regression")
            phases[stage] = span
        perf.append(dict(voter=i+1, leader=i+1 == ready["leader"], avg_cpu_cores=cpu,
                         rss_hwm_KiB=post["memory_KiB"]["VmHWM"],
                         io_delta={k: post["io"][k]-pre["io"][k] for k in post["io"]},
                         status_counter_delta=net, native_phase_delta=phases))
    check(len(perf) == 3, "missing voter profile")
    splits = {}
    endpoints = ("start", "encoded", "connected", "sent", "received", "ack")
    for kind in ("read", "write"):
        splits[kind] = {f"{a}_to_{b}": dist([r[b+"_ns"] - r[a+"_ns"] for r in samples if r["kind"] == kind])
                        for a, b in zip(endpoints, endpoints[1:])}
    worst = max(samples, key=lambda row: row["ack_latency_ns"])
    return dict(worst_foreground=dict(kind=worst["kind"], pair=worst["pair"],
                                      ack_ns=worst["ack_latency_ns"]),
                binary_sha256=start["binary_sha256"], mode=start["mode"], rows=n,
                pairs=pairs, checkpoint_after=start["checkpoint_after"], digest=result["digest"],
                timed=expected, actor_endpoints=actor, voter_resources=perf, client_splits=splits,
                sampled_max_rss_sum_KiB=max(row["rss_sum_KiB"] for row in usage),
                sampled_max_path_allocated_B=max(row["path_allocated_B"] for row in usage),
                sampled_peak_growth_B=max(row["path_allocated_B"] for row in usage)-usage[0]["path_allocated_B"])


def report(paths):
    rows = []
    for path in paths:
        raw = path.read_bytes()
        parsed = [json.loads(line) for line in raw.splitlines()]
        summary = verify(parsed)
        summary["trace_sha256"] = hashlib.sha256(raw).hexdigest()
        rows.append((parsed[0], summary))
    if len(rows) > 1:
        keys = ("binary_sha256", "harness_sha256", "fixture_sha256", "rows", "pairs", "checkpoint_after",
                "checkpoint_scope", "sample_ms", "workload", "scope")
        reference = rows[0][0]
        for head, entry in rows:
            check(all(head[k] == reference[k] for k in keys)
                  and all(head["host"][k] == reference["host"][k] for k in (
                      "kernel", "arch", "model", "cpu_affinity", "filesystem", "python"))
                  and entry["digest"] == rows[0][1]["digest"], "unmatched environment/workload/scope")
        if reference["mode"] != "full":
            identities = {tuple((c["applied"], c["sequence"]) for c in r["actor_endpoints"]["cuts"])
                          for _, r in rows}
            check(len(identities) == 1, "engine comparators did not checkpoint at the same cut")
        check(len({result["trace_sha256"] for _, result in rows}) == len(rows), "duplicate trial")
    return [result for _, result in rows]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", type=Path, nargs="+")
    print(json.dumps(report(parser.parse_args().traces), indent=2, sort_keys=True, allow_nan=False))
