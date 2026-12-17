"""Read-only static gate for the archived TITAN v1 import subset; never a cutover gate."""
import argparse
import json
import re
import sys
from pathlib import Path

BASELINE = "5b4bf4a1ef61514a93887a06670e369e253b8d22"
LIMIT = 4 * 1024 * 1024
IDENT = re.compile(r"[a-z][a-z0-9_]{0,62}", re.ASCII)
# SQL identifiers are not quoted by the archival lab importer. Avoid keywords.
RESERVED = set("""all alter analyze and any array as asc authorization begin both by case cast
check collate column commit constraint create cross current_date current_role current_time
current_timestamp current_user default delete desc distinct do drop else end except explain
false fetch for foreign from full grant group having in index inner insert intersect into
is join lateral leading left like limit localtime localtimestamp natural not null offset
on only or order outer primary references returning right rollback row select session_user
set some symmetric table then to trailing true union unique update user using values
variadic verbose when where window with""".split())
# No additional application-wide feature has been certified by this schema checker.
# In particular, even an empty list makes no certification about query execution.
SAFE_FEATURES = set()
TABLE_FIELDS = {"schema","name","columns","primary_key","constraints"}
COL_FIELDS = {"name","pg_type","nullable","default"}
ROOT_FIELDS = {"version","source_profile","inventory_complete","tables","required_features"}
FK_FIELDS = {"kind","columns","target","on_delete","on_update","match","deferrable","validated"}
UQ_FIELDS = {"kind","columns","nulls_not_distinct","deferrable","validated"}
TYPES = {"bigint":"bigint","int8":"bigint","text":"text"}


class Invalid(Exception):
    def __init__(self, path, reason):
        self.path, self.reason = path, reason


def expect(cond, path, msg):
    if not cond:
        raise Invalid(path, msg)


def keys(obj, req, path):
    expect(type(obj) is dict, path, "Expected JSON object.")
    expect(req == set(obj), path, "Missing or unexpected field (strict version 1 contract).")


def seq(x, path, max_len=8192):
    expect(type(x) is list and len(x) <= max_len, path, "Expected bounded JSON array.")
    return x


def string(x, path):
    expect(type(x) is str and 0 < len(x) <= 512, path, "Expected nonempty string, <=512 characters.")
    return x


def boolean(x, path):
    expect(type(x) is bool, path, "Expected explicit JSON Boolean.")
    return x


def unique_json(pairs):
    out = {}
    for k,v in pairs:
        if k in out:
            raise Invalid("$", "Duplicate JSON object key.")
        out[k] = v
    return out


def reject_constant(_):
    raise Invalid("$", "Nonfinite or nonstandard JSON constant.")


def report(verdict, findings):
    return {"version":1,"baseline":BASELINE,"scope":"static-only","verdict":verdict,
            "cutover_authorized":False,"import_attempted":False,"findings":findings}


def audit(obj):
    findings, tables, edges = [], {}, {}
    def block(path, code, reason):
        findings.append({"path":path,"code":code,"reason":reason})

    def ident(x, p):
        string(x,p)
        if not IDENT.fullmatch(x) or x in RESERVED:
            block(p, "identifier", "Unquoted portable identifier required by bounded importer.")
        return x

    keys(obj,ROOT_FIELDS,"$")
    expect(type(obj["version"]) is int and obj["version"] == 1, "$.version", "Unsupported inventory version.")
    if not boolean(obj["inventory_complete"], "$.inventory_complete"):
        block("$.inventory_complete","incomplete","Inventory is incomplete or unattested.")
    sp = obj["source_profile"]
    keys(sp,{"encoding","collation"},"$.source_profile")
    if string(sp["encoding"],"$.source_profile.encoding").upper() != "UTF8":
        block("$.source_profile.encoding","encoding","Only PostgreSQL UTF8 is modeled.")
    if string(sp["collation"],"$.source_profile.collation") not in {"C","POSIX"}:
        block("$.source_profile.collation","collation","Locale, ICU, non-deterministic and unknown collations are not qualified.")
    for i,f in enumerate(seq(obj["required_features"],"$.required_features")):
        p = f"$.required_features[{i}]"
        if string(f,p) not in SAFE_FEATURES:
            block(p,"feature","Application/catalog feature is outside the static import subset.")
    entries = seq(obj["tables"],"$.tables",4096)
    if not entries:
        block("$.tables","empty","No tables declared; an empty manifest is not a qualification.")
    for ti,t in enumerate(entries):
        p = f"$.tables[{ti}]"
        keys(t,TABLE_FIELDS,p)
        ns = ident(t["schema"],p+".schema")
        if ns != "public":
            block(p+".schema","namespace","Only explicitly public tables are in the bounded import subset.")
        name = ident(t["name"],p+".name")
        if name == "p4_transfer_manifest":
            block(p+".name","reserved-table","Reserved transfer manifest name.")
        expect((ns,name) not in tables,p+".name","Repeated table identity.")
        cols = {}
        col_list = seq(t["columns"],p+".columns")
        if not 1 <= len(col_list) <= 256:
            block(p+".columns","column-count","TITAN requires 1..256 columns per relation.")
        for ci,c in enumerate(col_list):
            cp = f"{p}.columns[{ci}]"
            keys(c,COL_FIELDS,cp)
            n = ident(c["name"],cp+".name")
            expect(n not in cols,cp+".name","Repeated column name.")
            ty = " ".join(string(c["pg_type"],cp+".pg_type").lower().split())
            nullable = boolean(c["nullable"],cp+".nullable")
            cols[n] = (TYPES.get(ty),nullable)
            if ty not in TYPES:
                if re.match(r"^(numeric|decimal)(\s*\(|$)",ty):
                    block(cp+".pg_type","decimal-precision","Bare NUMERIC/DECIMAL maps to f64; parameterized forms are rejected. No exact-decimal equivalence.")
                elif ty in {"smallint","int2","integer","int","int4"}:
                    block(cp+".pg_type","integer-width","TITAN accepts i64 for these aliases; narrower PostgreSQL overflow limits are not preserved.")
                elif ty in {"bool","boolean","real","float","float4","double precision","float8"}:
                    block(cp+".pg_type","outside-importer","Outside the archived BIGINT/TEXT importer, even when native syntax exists.")
                else:
                    block(cp+".pg_type","unqualified-type","No exact source-to-TITAN type semantics qualified for this import path.")
            if c["default"] is not None:
                # Defaults are schema metadata; do not emit their expression text.
                string(c["default"],cp+".default")
                block(cp+".default","column-default","Column defaults, identities and generators are not qualified by the archived importer.")
        pk = seq(t["primary_key"],p+".primary_key",256)
        for ki,k in enumerate(pk):
            ident(k,f"{p}.primary_key[{ki}]")
            expect(k in cols,p+".primary_key","Primary key names an undeclared column.")
        if len(pk) != 1 or cols[pk[0]] != ("bigint",False):
            block(p+".primary_key","primary-key","Requires a single nonnullable BIGINT primary key.")
        tables[(ns,name)] = (p,cols,pk,t)
        edges[(ns,name)] = set()
    for key,(p,cols,pk,t) in tables.items():
        seen_fk, seen_uq = set(), set()
        for i,k in enumerate(seq(t["constraints"],p+".constraints")):
            kp = f"{p}.constraints[{i}]"
            expect(type(k) is dict and "kind" in k,kp,"Constraint object requires kind.")
            kind = string(k["kind"],kp+".kind")
            if kind not in {"unique","foreign_key"}:
                # Unknown constraints must stop the gate; never parse arbitrary SQL.
                block(kp,"constraint-kind","Unqualified constraint kind (e.g. CHECK, exclusion or trigger).")
                continue
            keys(k,UQ_FIELDS if kind=="unique" else FK_FIELDS,kp)
            names = seq(k["columns"],kp+".columns",256)
            for n in names:
                ident(n,kp+".columns")
                expect(n in cols,kp+".columns","Constraint names an undeclared column.")
            if len(names) != 1:
                block(kp+".columns","composite","Composite or empty constraint is not supported.")
            deferred = boolean(k["deferrable"],kp+".deferrable")
            valid = boolean(k["validated"],kp+".validated")
            if deferred or not valid:
                block(kp,"constraint-validation","Only immediately checked, validated constraints qualified.")
            if kind == "unique":
                if boolean(k["nulls_not_distinct"],kp+".nulls_not_distinct"):
                    block(kp,"unique-null","NULLS NOT DISTINCT is not qualified.")
                if len(names)==1:
                    if names[0] in seen_uq or names[0] in pk:
                        block(kp,"redundant-constraint","Redundant unique constraints not modeled.")
                    seen_uq.add(names[0])
                continue
            target = k["target"]
            keys(target,{"schema","table","columns"},kp+".target")
            tk = (ident(target["schema"],kp+".target.schema"),ident(target["table"],kp+".target.table"))
            tn = seq(target["columns"],kp+".target.columns",256)
            for x in tn: ident(x,kp+".target.columns")
            actions = tuple(string(k[a],kp+"."+a) for a in ("on_delete","on_update","match"))
            if actions != ("NO ACTION","NO ACTION","SIMPLE"):
                block(kp,"fk-action","Only NO ACTION, MATCH SIMPLE is qualified; no cascading or deferred downgrade.")
            if len(names)==1:
                if names[0] in seen_fk:
                    block(kp,"multiple-fk","Multiple foreign keys on one column are not modeled.")
                seen_fk.add(names[0])
            if tk not in tables:
                block(kp,"fk-target","Foreign-key parent not in selected inventory.")
                continue
            _,parent_cols,parent_pk,_ = tables[tk]
            if len(tn)!=1 or tn!=parent_pk or tn[0] not in parent_cols:
                block(kp,"fk-target","Foreign key must target the selected parent's single primary key.")
            elif len(names)==1 and (cols[names[0]][0] is None or cols[names[0]][0]!=parent_cols[tn[0]][0]):
                block(kp,"fk-type","Reference types are unknown or incompatible.")
            edges[key].add(tk)

    # Kahn-style elimination in linear time; self/cyclic references are not qualified.
    children = {k:set() for k in edges}
    for child,parents in edges.items():
        for parent in parents:
            children[parent].add(child)
    ready = [k for k,ps in edges.items() if not ps]
    count = 0
    while ready:
        k = ready.pop(); count += 1
        for child in children[k]:
            edges[child].remove(k)
            if not edges[child]: ready.append(child)
    if count != len(edges):
        block("$.tables","fk-cycle","Cycle or self-reference prevents the qualified parent-first import.")
    return report("blocked" if findings else "eligible-static-subset", findings)


def evaluate(obj):
    try:
        return audit(obj)
    except Invalid as exc:
        return report("invalid",[{"path":exc.path,"code":"invalid-manifest","reason":exc.reason}])


def read_report(path):
    try:
        with path.open("rb") as f:
            raw=f.read(LIMIT+1)
        expect(len(raw)<=LIMIT,"$","Inventory exceeds 4 MiB limit.")
        obj=json.loads(raw.decode("utf-8"), object_pairs_hook=unique_json, parse_constant=reject_constant)
        return evaluate(obj)
    except Invalid as exc:
        return report("invalid",[{"path":exc.path,"code":"invalid-manifest","reason":exc.reason}])
    except (OSError,ValueError,RecursionError):
        return report("invalid",[{"path":"$","code":"invalid-manifest","reason":"Unreadable or invalid UTF-8 JSON inventory."}])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest",type=Path)
    result = read_report(parser.parse_args().manifest)
    print(json.dumps(result,sort_keys=True,allow_nan=False))
    return {"eligible-static-subset":0,"blocked":1,"invalid":2}[result["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
