#!/usr/bin/env python3
"""Directed perturbations on real native transcripts. All changes in-memory."""
import argparse
import json
from pathlib import Path

from verify_native import check, records, verify


def controls():
    def first(data):
        return data["detail"].startswith("#2 ")

    def startup(data):
        return data["kind"] == "startup" and data["term"] == 1

    def change(path, value):
        def mutate(data):
            for part in path[:-1]:
                data = data[part]
            data[path[-1]] = value
        return mutate

    def bad_nonce(data):
        req = data["request"]
        req["guarded_request_id"] = req["guarded_request_id"][:-16] + "000000000000001f"

    def aggregate(data):
        return data["kind"] == "sample" and data["status"]["engine"]["prepared_reads"]["aggregates"]

    def histogram(data):
        return data["kind"] == "sample" and data["status"]["group_commit"]["sizes"]

    yield "committed_future", 1, first, change(("commit",), 3), "impossible committed frontier"
    yield "lost_slot", 1, first, None, "native slot mismatch at 2"
    yield "substituted_verb", 1, first, change(("detail",), "#2 SELECT applied"), "native slot mismatch at 2"
    yield "reopened_prefix", 1, startup, change(("commit",), 0), "incorrect reopened frontier"
    yield "missing_aggregate", 0, aggregate, change(("status", "engine", "prepared_reads", "aggregates"), 0), "read-path totals mismatch"
    yield "nonce", 0, lambda e: e.get("label") == "insert", bad_nonce, "fresh receipt sequence mismatch"
    yield "histogram", 0, histogram, change(("status", "group_commit", "sizes"), {}), "native group histogram mismatch"
    yield "footer", 0, lambda e: e["kind"] == "complete", None, "incomplete native trace"


def run(folder):
    report = verify(*records(folder))
    rejected = []
    for name, stream, match, mutate, reason in controls():
        touched = []
        def corrupt(source):
            for row in source:
                if not touched and match(row):
                    touched.append(True)
                    if mutate is None:
                        continue
                    mutate(row)
                yield row

        readers = list(records(folder))
        readers[stream] = corrupt(readers[stream])
        try:
            verify(*readers)
        except ValueError as err:
            check(touched and reason in str(err), f"{name}: unrelated failure {err}")
            rejected.append(name)
        else:
            raise RuntimeError(f"unreached or accepted corruption: {name}")
    return dict(valid_index=report["final_index"], rejected=rejected)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(run(parser.parse_args().folder), sort_keys=True))
