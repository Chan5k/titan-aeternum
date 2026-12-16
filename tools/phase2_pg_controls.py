"""Negative controls. Mutate copies of results, never source traces or real databases."""
import copy
import gzip
import json
from phase2_pg_diff import ROOT, compare
from phase2_pg_verify import verify

with gzip.open(ROOT/"evidence/phase2-pg-fixed.jsonl.gz","rt", encoding="utf-8") as file:
    cases = [json.loads(line) for line in file]


def test(label, kind, edit):
    item = copy.deepcopy(next(q for q in cases if q["kind"] == kind))
    case = (kind, item["sql"], item["expected_state"])
    verify(compare(case, item["titan"], item["pg"]), ("unmodified control", label))
    edit(item)
    verify(not compare(case, item["titan"], item["pg"]), ("false positive", label))
    print("Rejected:", label)


test("one-unit error next to signed minimum", "boundary", lambda x:x["titan"]["rows"][0].__setitem__(0, -(1 << 63)+1))
test("wrong ordering", "ordinal", lambda x:x["titan"]["rows"].reverse())
test("missing group", "group_alias", lambda x:x["titan"]["rows"].pop())
test("boolean in place of integer", "ordinal", lambda x:x["titan"]["rows"][0].__setitem__(1, True))
test("incorrect mutation count", "setup", lambda x:x["titan"].update(affected=99))
test("incorrect error type", "overflow", lambda x:x["titan"].update(error="division by zero"))
test("oracle unexpectedly accepted invalid input", "distinct", lambda x:x["pg"].clear())
test("partial state after failed mutation", "rollback", lambda x:x["titan"]["rows"][0].__setitem__(1, 0))
test("silent AVG cancellation", "wide_avg", lambda x:x["titan"]["rows"][0].__setitem__(0, 0.0))
test("false rather than NULL", "group_alias", lambda x:x["titan"]["rows"][-1].__setitem__(0, False))
print("10/10 independent in-memory corruptions rejected")

