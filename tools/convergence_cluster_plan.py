#!/usr/bin/env python3
"""Compile declarative, local TITAN lab topology plans. Never provision resources."""

import argparse
import json
import re
import stat
import sys
from pathlib import Path

MAX_MANIFESTS = 64
MAX_BYTES = 16_384
KEYS = {"schema_version", "name", "profile", "base_port"}
PROFILES = {"single-voter": 1, "replicated-three": 3}
ROLES = {
    "operator": "TITAN_TOKEN",
    "peer": "TITAN_PEER_TOKEN",
    "reader": "TITAN_READER_TOKEN",
    "writer": "TITAN_WRITER_TOKEN",
}
NAME_RE = re.compile(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*", re.ASCII)


class PlanError(ValueError):
    """Public errors must not echo caller input or suspected secrets."""


def parse_manifest(raw: bytes) -> dict:
    if len(raw) > MAX_BYTES:
        raise PlanError("manifest is too large")

    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise PlanError("duplicate JSON field")
            obj[key] = value
        return obj

    def refuse_constant(_):
        raise PlanError("non-finite JSON numbers are not allowed")

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=refuse_constant)
    except PlanError:
        raise
    except (UnicodeError, ValueError, RecursionError):
        raise PlanError("invalid UTF-8 JSON manifest") from None


def read_manifest(path: Path) -> dict:
    # Manifests contain no values for credentials. Reject non-regular inputs;
    # symlink/device checks apply to ordinary trusted local operator files, not
    # a boundary against concurrent hostile filesystem changes.
    try:
        if path.suffix.lower() != ".json" or not stat.S_ISREG(path.lstat().st_mode):
            raise PlanError("expected a regular, non-symlink .json manifest")
        with path.open("rb") as stream:
            return parse_manifest(stream.read(MAX_BYTES + 1))
    except OSError:
        raise PlanError("unable to read a manifest") from None


def make_plan(manifest: dict) -> dict:
    if type(manifest) is not dict or set(manifest) != KEYS:
        raise PlanError("manifest must contain exactly schema_version, name, profile and base_port")
    if type(manifest["schema_version"]) is not int or manifest["schema_version"] != 1:
        raise PlanError("unsupported schema version")
    name = manifest["name"]
    if type(name) is not str or len(name) > 40 or not NAME_RE.fullmatch(name):
        raise PlanError("name must be a short lowercase ASCII slug")
    profile = manifest["profile"]
    if type(profile) is not str or profile not in PROFILES:
        raise PlanError("profile must be single-voter or replicated-three")
    count = PROFILES[profile]
    first = manifest["base_port"]
    if type(first) is not int or not (20_000 <= first <= 39_999 - count + 1):
        raise PlanError("entire port range must fit lab policy 20000-39999")

    root = f"state/clusters/cluster-{name}"
    endpoints = {i: f"127.0.0.1:{first+i-1}" for i in range(1, count+1)}
    peers = ",".join(f"{i}={addr}" for i, addr in endpoints.items())
    voters = []
    for i, endpoint in endpoints.items():
        store = f"{root}/voter-{i}"
        voters.append({
            "id": i,
            "listen": endpoint,
            "relative_data_dir": store,
            "native_arguments": ["--id", str(i), "--peers", peers, "--bind", endpoint, "--data", store],
        })
    return {
        "name": name, "profile": profile, "fixed_membership": True,
        "quorum": count // 2 + 1, "state": "planned_not_provisioned",
        "relative_cluster_root": root, "voters": voters,
        "secret_references": {
            env: f"ref://convergence/{name}/{role}" for role, env in ROLES.items()
        },
        "transport_policy": "local_native_loopback_only",
        "offline_backup_scope": (
            "existing_stopped_group_tool_requires_at_least_three_voters"
            if count == 1 else "existing_stopped_group_tool; rehearsal_required"
        ),
    }


def plan_inventory(manifests: list) -> dict:
    if not 1 <= len(manifests) <= MAX_MANIFESTS:
        raise PlanError("supply between 1 and 64 manifests")
    names = set()
    endpoints = set()
    rows = []
    for manifest in manifests:
        row = make_plan(manifest)
        if row["name"] in names:
            raise PlanError("duplicate cluster name in supplied inventory")
        names.add(row["name"])
        for voter in row["voters"]:
            if voter["listen"] in endpoints:
                raise PlanError("overlapping port ranges in supplied inventory")
            endpoints.add(voter["listen"])
        rows.append(row)
    return {
        "plan_version": 1, "state": "planned_not_provisioned",
        "checks_scope": "supplied_inventory_only; no OS port, storage, credential, or health checks",
        "clusters": sorted(rows, key=lambda row: row["name"]),
    }


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("manifest", nargs="+", type=Path, help="trusted local non-secret JSON inventory inputs")
    args = cli.parse_args(argv)
    try:
        if len(args.manifest) > MAX_MANIFESTS:
            raise PlanError("supply between 1 and 64 manifests")
        output = plan_inventory([read_manifest(file) for file in args.manifest])
    except PlanError as error:
        print(f"plan refused: {error}", file=sys.stderr)
        return 2
    print(json.dumps(output, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
