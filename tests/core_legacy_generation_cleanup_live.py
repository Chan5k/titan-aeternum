#!/usr/bin/env python3
"""Exercise legacy-default synchronous checkpoints after opening a generation store.

Build the hook binary/oracle as in core_serving_checkpoint_live.py, then run:
python3 -B tests/core_legacy_generation_cleanup_live.py --binary target/release/titan \
    --oracle target/release/examples/core_serving_snapshot_replay --work-parent /tmp

The optional --observe-prior-defect uses the archived prior hook binary to
demonstrate the two publications it should not have made, not a passing
qualification of that binary. Both modes use new disposable loopback voters.
"""
import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile

import core_serving_checkpoint_live as serving
from core_serving_checkpoint_live import IDS, Serving, check, evidence, selector, sha, suffix


def inventory(path):
    """Compare path creation/deletion, not length of the still-mutable WAL."""
    return sorted(p.name for p in path.iterdir())


def qualified_cut(before, after, cut):
    check(after["store"] == before["store"] and after["epoch"] == before["epoch"] + 2
          and after["sealed"] == 0 and after["active"] != before["active"]
          and after["checkpoint_id"] != before["checkpoint_id"]
          and after["first"] == cut + 1 and after["checkpoint_sequence"] == cut,
          "no actual rotation followed by one published generation")


class Legacy(Serving):
    legacy = False

    def start(self, i):
        if not self.legacy:
            super().start(i)
            return
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        # Crucial: omit TITAN_CHECKPOINT_MODE entirely. Not 'legacy-sync',
        # which intentionally rejects opening a generation-enabled store.
        env.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1",
                   TITAN_CHECKPOINT_TEST_DIR=str(self.gates[i]))
        check(i not in self.processes, "unexpected double start")
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    def maintenance(self, i, blocked=None, prior=False):
        m = self.ok(i, {"type": "maintenance_status"})["result"]
        check(m["mode"] == "legacy" and m["generations_enabled"] is True
              and m["worker_count"] == 0 and m["poisoned"] is False,
              "not inline default generation maintenance")
        if not prior:
            check(m["execution"] == "inline-generation", "wrong execution path")
        if blocked is not None:
            check(m["cleanup_pending"] is blocked and
                  m["blocked_reason"] == ("cleanup_pending" if blocked else None) and
                  m["state"] == ("blocked" if blocked else "idle"),
                  f"unexpected cleanup condition {m}")
        return m

    def prepare(self):
        expired, oldest, newest = self.setup()
        self.verify_rows("background_seed")
        for i in IDS:
            # Previously selected state is real, rather than a newly enabled
            # empty generation. Exercise the exact restart transition asked for.
            request = super().maintenance(i)
            accepted = self.ok(i, {"type": "engine_checkpoint"})["result"]
            check(accepted["completed"] is False, "bootstrap not background")

            def completed():
                next_status = super(Legacy, self).maintenance(i)
                return next_status if next_status["published"] == request["published"] + 1 else None
            self.until(completed, "original opt-in publication")
            before = selector(self.engine(i))
            check(before["checkpoint_sequence"] == self.index, "wrong initial cut")
            self.cuts[i] = (self.index, before["checkpoint_id"])
        for i in IDS:
            self.stop(i)
        self.exact("background_pre_switch", IDS)
        self.legacy = True
        for i in IDS:
            self.start(i)
        self.elect_next()
        self.verify_rows("legacy_after_switch")
        return expired, oldest, newest

    def rejected(self, i):
        before = self.current(i)
        engine = self.engine(i)
        selected, paths = selector(engine), inventory(engine)
        m = self.maintenance(i, blocked=True)
        req = {"type": "checkpoint"}
        mark = self.gates[i] / "trigger"
        mark.touch(exist_ok=False)
        # Multiple real Raft heartbeat periods, not a sleep-only oracle.
        counts = {p["id"]: p["received"] for p in before["peers"] if p["id"] == self.leader or i == self.leader}

        def advanced():
            return True if all(p["received"] >= counts[p["id"]] + 2
                               for p in self.current(i)["peers"] if p["id"] in counts) else None
        check(counts, "no peer progress oracle")
        self.until(advanced, "actor running while automatic gate is blocked")
        # No requirement that the test trigger gets consumed while blocked.
        mark.unlink(missing_ok=True)
        reply = [self.request(i, req) for _ in range(2)]
        after = self.maintenance(i, blocked=True)
        check(all(r.get("ok") is False and r.get("code") == "MAINTENANCE_BLOCKED" for r in reply)
              and selector(engine) == selected and inventory(engine) == paths
              and after["captures"] == m["captures"] and after["selector_commits"] == m["selector_commits"]
              and self.current(i)["snapshot_index"] == before["snapshot_index"],
              "allocations or Raft compaction occurred on a blocked attempt")
        evidence("sticky_refusal", voter=i, index=self.index, replies=reply, manifest=selected,
                 paths=paths, status=after, peer_progress_from=counts, raft_before=before["snapshot_index"])

    def positive(self, entry):
        expired, oldest, newest = self.prepare()
        i = self.leader
        gate, engine = self.gates[i], self.engine(i)
        m = self.maintenance(i, blocked=False)
        before = selector(engine)
        start = self.index
        raft = self.current(i)["snapshot_index"]
        check(self.index == m["sequence"] and m["debt_bytes"] > 0, "missing preexisting foreground WAL")
        fail = gate / "fail_cleanup"
        fail.touch(exist_ok=False)
        paused_selector = None
        if entry == "manual":
            (gate / "pause_sync").touch(exist_ok=False)
            with self.connect(i, {"type": "checkpoint"}) as sock:
                self.until(lambda: True if (gate / "paused_sync").exists() else None,
                           "manual selector renamed before sync")
                paused_selector = selector(engine)
                qualified_cut(before, paused_selector, start)
                check(not select.select([sock], [], [], 0)[0], "ACK before selector barrier")
                (gate / "pause_sync").unlink()
                with sock.makefile("rb") as stream:
                    reply = json.loads(stream.readline())
            check(reply == {"ok": True, "result": {"id": i, "applied_index": start,
                                                   "commit_index": start, "cleanup_pending": True}},
                  f"manual ACK did not report durable-but-unreclaimed result: {reply}")
            check(self.current(i)["snapshot_index"] == start, "manual Raft cut not durably applied")
        else:
            reply = None
            (gate / "trigger").touch(exist_ok=False)

            def done():
                got = self.maintenance(i)
                return got if got["state"] == "blocked" else None
            self.until(done, "legacy automatic cleanup block")
            check(not (gate / "trigger").exists() and self.current(i)["snapshot_index"] == raft,
                  "test did not drive the automatic Engine-only path")
        failed = self.maintenance(i, blocked=True)
        selected = selector(engine)
        qualified_cut(before, selected, start)
        check(paused_selector is None or paused_selector == selected, "manual ACK selected another cut")
        self.cuts[i] = (start, selected["checkpoint_id"])
        prior_page = engine / f"checkpoint-{before['checkpoint_id']:016x}.pages"
        check(prior_page.is_file() and sha(prior_page) == before["pages_sha256"]
              and failed["debt_bytes"] == 0 and failed["selector_commits"] == m["selector_commits"] + 1
              and failed["captures"] == m["captures"] + 1
              and failed["last"]["cleanup_pending"] is True, "cleanup error did not leave real orphan")
        faulty_paths = inventory(engine)
        evidence("initial_publication", entry=entry, voter=i, index=start, reply=reply,
                 previous=before, selected=selected, pre_sync_selector=paused_selector,
                 had_reply_before_sync=False if entry == "manual" else None,
                 status=failed, paths=faulty_paths)
        # Block must be sticky even after the injected fault clears.
        fail.unlink()
        fresh = self.change("cleanup_blocked")
        for op, disposition in (expired, oldest, newest):
            self.retry("cleanup_blocked_boundary", op,
                       "expired" if (op, disposition) == oldest else disposition)
        self.verify_rows("guarded_sql_while_cleanup_pending")
        self.rejected(i)
        ack_wal = suffix(engine, selected, self.maintenance(i, blocked=True)["sequence"])
        self.stop(i)
        self.exact("blocked_before_raft_replay", [i])

        # Force startup's cleanup itself to fail. The durable selector and
        # active WAL must remain readable; a cold process cannot just clear
        # the in-memory warning by forgetting that failure.
        obstruct = gate / "fail_recovery_cleanup"
        obstruct.touch(exist_ok=False)
        self.elect_next()
        self.start(i)
        self.verify_rows("reopened_with_cleanup_still_pending")
        m = self.maintenance(i, blocked=True)
        check(selector(engine) == selected and inventory(engine) == faulty_paths
              and prior_page.exists() and m["selector_commits"] == 0,
              "reopen rebuilt while verified cleanup was unavailable")
        self.rejected(i)
        self.retry("still_pending", fresh, "retained")
        self.change("still_pending")
        self.verify_rows("still_pending_foreground")
        self.stop(i)
        before_reopen = suffix(engine, selected, self.index)
        check(before_reopen["frames"] > ack_wal["frames"], "missing durable writes after failed recovery")
        self.exact("still_pending_before_raft_replay", [i])

        obstruct.unlink()
        self.start(i)
        self.verify_rows("clean_recovery")
        m = self.maintenance(i, blocked=False)
        check(selector(engine) == selected and not prior_page.exists()
              and suffix(engine, selected, m["sequence"]) == before_reopen
              and set(inventory(engine)) < set(faulty_paths),
              "verified recovery did not shrink orphan inventory exactly in place")
        evidence("recovery_cleared", voter=i, index=self.index, selected=selected, maintenance=m,
                 before_paths=faulty_paths, after_paths=inventory(engine), wal=before_reopen)
        final_reply = self.request(i, {"type": "checkpoint"})
        check(final_reply == {"ok": True, "result": {"id": i, "applied_index": self.index,
                                                         "commit_index": self.index}},
              f"normal checkpoint ACK changed: {final_reply}")
        next_cut = selector(engine)
        qualified_cut(selected, next_cut, self.index)
        check(suffix(engine, next_cut, self.index)["frames"] == 0
              and self.maintenance(i, blocked=False)["selector_commits"] == 1
              and self.current(i)["snapshot_index"] == self.index, "fresh synchronous checkpoint did not finish")
        self.cuts[i] = (self.index, next_cut["checkpoint_id"])
        evidence("clean_publication", reply=final_reply, selector=next_cut, voter=i, index=self.index)
        self.retry("after_recovery", fresh, "retained")
        self.verify_rows("final")
        for j in IDS:
            self.stop(j)
        self.exact("final", IDS)
        evidence("complete", status="passed", entry=entry, final_index=self.index)

    def prior_defect(self):
        self.prepare()
        i = self.leader % 3 + 1
        gate, engine = self.gates[i], self.engine(i)
        self.maintenance(i, prior=True)
        before = selector(engine)
        (gate / "pause_sync").touch(exist_ok=False)
        req = {"type": "checkpoint"}
        with self.connect(i, req) as socket:
            self.until(lambda: True if (gate / "paused_sync").exists() else None,
                       "prior inline selector renamed")
            # Verify and establish the new authority before changing any
            # path. Never touch any selected file. A directory cannot be
            # removed by the old retirement loop's remove_file(2).
            selected = selector(engine)
            qualified_cut(before, selected, self.index)
            fd = os.open(engine, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            obsolete = engine / f"checkpoint-{before['checkpoint_id']:016x}.pages"
            check(obsolete.is_file() and sha(obsolete) == before["pages_sha256"], "expected retired pages")
            obsolete.rename(self.root / "deselected-checkpoint.pages")
            obsolete.mkdir()
            check(not select.select([socket], [], [], 0)[0], "ACK before synchronous release")
            (gate / "pause_sync").unlink()
            with socket.makefile("rb") as stream:
                reply = json.loads(stream.readline())
        check(reply == {"ok": True, "result": {"id": i, "applied_index": self.index,
                                              "commit_index": self.index}}
              and obsolete.is_dir(), "prior defect control did not retain true unlink failure")
        self.cuts[i] = (self.index, selected["checkpoint_id"])
        first = self.change("prior_defect")
        self.verify_rows("prior_still_serving")
        another = self.request(i, req)
        next_cut = selector(engine)
        qualified_cut(selected, next_cut, self.index)
        check(another.get("ok") is True and obsolete.is_dir(), "prior bug not reproduced")
        obsolete.rmdir()
        self.cuts[i] = (self.index, next_cut["checkpoint_id"])
        evidence("observed_prior_defect", first_ack=reply, second_ack=another,
                 first_selector=selected, second_selector=next_cut, voter=i, fixture_obstacle="obsolete_checkpoint_directory")
        self.retry("prior_receipt", first, "retained")
        self.verify_rows("prior_before_oracle")
        for j in IDS:
            self.stop(j)
        self.exact("prior_defect", IDS)
        evidence("complete", status="prior_defect_observed", final_index=self.index)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("--binary", "--oracle", "--work-parent"):
        parser.add_argument(name, required=True, type=Path)
    parser.add_argument("--observe-prior-defect", action="store_true")
    args = parser.parse_args()
    binary, oracle, parent = [p.resolve(strict=True) for p in (args.binary, args.oracle, args.work_parent)]
    check(os.name == "posix" and binary.is_file() and oracle.is_file() and parent.is_dir(),
          "Linux candidate binary, oracle and existing scratch parent required")
    evidence("begin", trace_schema=1, binary_sha256=sha(binary), oracle_sha256=sha(oracle),
             sources={Path(p).name: sha(Path(p)) for p in (__file__, serving.__file__, serving.b2.__file__,
                      serving.harness.__file__, serving.launcher.__file__,
                      Path(serving.__file__).resolve().parents[1] / "examples/core_serving_snapshot_replay.rs")})
    for case in ("prior",) if args.observe_prior_defect else ("manual", "automatic"):
        evidence("case", entry=case)
        with tempfile.TemporaryDirectory(prefix="titan-legacy-generation-", dir=parent) as tmp:
            test = Legacy(binary, Path(tmp), oracle)
            try:
                if case == "prior":
                    test.prior_defect()
                else:
                    test.positive(case)
            finally:
                test.dispose()


if __name__ == "__main__":
    main()
