#!/usr/bin/env python3
"""Replay the three-voter guarded workload using verified native V3 applies."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile

from core_qualification_guarded_live import PrivateCluster, check, evidence, run


class IncrementalCluster(PrivateCluster):
    def __init__(self, binary, root):
        super().__init__(binary, root)
        self.verified_indices = set()
        self.requests = set()

    def start(self, i):
        check(i not in self.processes, "unexpected double start")
        cfg = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        cfg.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1")
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=cfg, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            )

    def connect(self, i, req):
        sock = super().connect(i, req)
        # The uncertain request is sent directly, before the original
        # response is consumed. Its replay is not a fresh point mutation.
        if self._update(req) and req.get("params") == [13, 2]:
            self.requests.add(req.get("guarded_request_id") or req.get("request_id"))
        return sock

    @staticmethod
    def _update(req):
        return req.get("type") == "sql" and req.get("sql", "").upper().startswith("UPDATE")

    def ok(self, i, req):
        identity = req.get("guarded_request_id") or req.get("request_id")
        previous = identity is not None and identity in self.requests
        reply = super().ok(i, req)
        if self._update(req):
            if identity is not None:
                self.requests.add(identity)
            if not previous:
                engine = self.caught(i, reply["index"])["engine"]
                profile = engine["last_local_apply"]
                check(profile["index"] == reply["index"], "lost exact apply profile")
                check(profile["incremental"] is True and profile["logical_image_bytes"] == 0,
                      f"serving write bypassed V3: {profile}")
                check(profile["incremental_payload_bytes"] > 0 and engine["incremental_overlay"],
                      "point write had no physical row overlay")
                self.verified_indices.add(reply["index"])
        return reply


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path)
    args = parser.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    evidence(
        "incremental_begin",
        binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
        source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        inherited_harness_sha256=hashlib.sha256(
            Path(__file__).with_name("core_qualification_guarded_live.py").read_bytes()
        ).hexdigest(),
    )
    with tempfile.TemporaryDirectory(prefix="titan-core-incremental-", dir=parent) as tmp:
        cluster = IncrementalCluster(binary, Path(tmp))
        try:
            run(cluster)
            check(len(cluster.verified_indices) >= 132, "insufficient exact V3 apply observations")
            evidence("incremental_profiles", indices=sorted(cluster.verified_indices),
                     logical_image_bytes_each=0, nonzero_overlay_payload=True)
        finally:
            cluster.dispose()


if __name__ == "__main__":
    main()
