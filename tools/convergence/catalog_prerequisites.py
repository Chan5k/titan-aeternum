#!/usr/bin/env python3
"""Offline prerequisite map from one verified archived, empty Bastion catalog."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys

ARCHIVE_SHA="7f56a518214f8773076b8f55ff9301d07822562a5892af4e81976719a9e256fd"
CATALOG_SHA="31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087"
SOURCE="ec7adcd94da4a53701648194eb509c8c3ae91f49"
SOURCE_TREE="43c5ac59db370707f75213770b012ef2cd7a9791"
BASELINE="5b4bf4a1ef61514a93887a06670e369e253b8d22"
LIMIT=1024*1024
IDENT=re.compile(r"[a-z][a-z0-9_]{0,62}",re.ASCII)
SHA=re.compile(r"[a-f0-9]{64}",re.ASCII)
SCHEMA_KEYS={"catalog_version","scope","schema","profile","migrations","extensions","relations",
             "tables","constraints","indexes","sequences","functions","triggers","dependencies",
             "internal_table_triggers","policies"}
TABLE_KEYS={"name","partition","rls","force_rls","columns"}
COL_KEYS={"position","name","type","type_namespace","type_name","type_modifier",
          "array_dimensions_declared","nullable","identity","generated","collation",
          "default_category","default_expression_sha256"}
CON_KEYS={"table","name","type","columns","foreign_target","delete_action","update_action",
          "delete_set_columns","match","deferrable","initially_deferred","validated",
          "no_inherit","supporting_index","definition_sha256"}
IDX_KEYS={"table","name","method","primary","unique","nulls_not_distinct","valid","ready","immediate",
          "key_columns","columns_total","columns","operator_classes","index_options","partial",
          "has_expression","predicate_sha256","definition_sha256"}
IDX_COLS={"position","name","key","expression","definition_sha256"}
SEQ_KEYS={"type","name","start","increment","min","max","cache","cycle","owned_by"}
TRIG_KEYS={"table","name","function_schema","function","enabled","row","timing","events",
           "has_when","argument_count","deferrable","initially_deferred","definition_sha256"}
FUNC_KEYS={"name","arguments","return_type","kind","language","volatility","strict",
           "security_definer","parallel","has_config","definition_sha256"}
DEP_KEYS={"source_type","source","target_type","target","dependency_kind"}
REL_KEYS={"name","kind","partition","persistence"}
EXT_KEYS={"name","schema","version"}
NUMERIC_SITES={("organizations","credit_balance"),
               ("credit_adjustments","amount"),("credit_adjustments","previous_balance"),
               ("credit_adjustments","new_balance"),("usage_records","quantity")}
ACTIONS={"NO ACTION","RESTRICT","CASCADE","SET NULL","SET DEFAULT"}
NATIVE="synthetic-native-subset-only"
SURFACE="ordinary-engine-surface-not-qualified"
OFFLINE="reviewed-offline-lab-only"
BLOCK="unqualified"
OPEN="evidence-gap"

EVIDENCE={
 "ordinary_archived":BASELINE,
 "native_bigint_text_import":"5a0c1ad18e9b4706b35d12e01fa024a02e25beb7",
 "typed_offline_pr19":{"head":"f6d973202bf93d9cd596392f640dfdffaa8cc5d8",
   "tested_source":"1906044587c4248e8b4cce6625b1c3a63006420c","tested_tree":"860a37c59333def1a6540454f2e96bac6023889d"},
 "bigint_fk_offline_pr18":{"head":"9e8502fa0a3ad4d1519987381db76c89d083fe3f",
   "tested_source":"27da596bc2193d67e9c21fce55088897d5892aa6","tested_tree":"195add1cd936a657640177277f95231abe925b91"},
}
CAPS={
 "bigint":(NATIVE,"Exact signed 64-bit keys in the one-table native import fixture."),
 "text":(NATIVE,"Ordinary text in the one-table native import fixture; no CITEXT equivalence."),
 "boolean":(SURFACE,"Native Boolean exists; pinned BIGINT/TEXT loader does not qualify Boolean import."),
 "integer_width":(BLOCK,"Preserve PostgreSQL int4 overflow and execution; do not silently widen."),
 "date":(BLOCK,"Need native calendar DATE with independent boundary and arithmetic tests."),
 "jsonb":(BLOCK,"Need exact JSONB numeric, comparison, operators, indexing and null semantics."),
 "text_array":(BLOCK,"Preserve dimensions, lower bounds, NULL elements and native array operators."),
 "timestamptz":(BLOCK,"Preserve absolute instant, precision, zone presentation and temporal expressions."),
 "citext":(BLOCK,"Require PostgreSQL-like case-folding, uniqueness and collation semantics; not TEXT."),
 "uuid":(OFFLINE,"Typed UUID representation, comparison and PK/UNIQUE reviewed only in isolated Rust labs."),
 "fixed_numeric_38_12":(OFFLINE,"Explicit finite NUMERIC(38,12) only; rejects scale excess and no implicit rounding."),
 "unconstrained_numeric":(BLOCK,"No equivalent arbitrary precision/scale implementation; neither f64 nor fixed decimal is acceptable."),
 "sequence_default":(BLOCK,"Need sequence allocation, ownership, restart, exact state and safe concurrent import."),
 "uuid_generated_default":(BLOCK,"Need native generated UUID defaults; the offline UUID lab does not implement gen_random_uuid()."),
 "timestamp_default":(BLOCK,"Need PostgreSQL transaction-stable timestamp default semantics."),
 "date_trunc_default":(BLOCK,"Need timezone-aware date_trunc/date cast semantics."),
 "literal_default":(BLOCK,"Reproduce each typed literal/default and omission semantics; static import gate does not qualify defaults."),
 "unknown_default_expression":(OPEN,"Require exact reviewed expression without disclosing any production literals."),
 "pk_bigint":(NATIVE,"Only single non-null BIGINT primary-key shape is qualified by the native fixture."),
 "pk_uuid":(OFFLINE,"Single-column UUID PK is offline typed evidence, not serving/import evidence."),
 "pk_other_type":(BLOCK,"Native import fixture does not establish a non-BIGINT key."),
 "pk_composite":(BLOCK,"Preserve ordered composite identity and all referencing tenant relationships."),
 "unique_simple":(SURFACE,"Single-column unique surface requires null/equality/update differential proof."),
 "unique_uuid":(OFFLINE,"Offline typed UUID can enforce simple unique values; not service/migration proof."),
 "unique_composite":(BLOCK,"Need exact ordered multicolumn uniqueness and conflict semantics."),
 "check":(BLOCK,"Need each CHECK expression, unknown/NULL truth behavior and rejection semantics."),
 "fk_simple_restrictive":(SURFACE,"Narrow matching scalar immediate NO ACTION-like surface only; no real target-service proof."),
 "fk_uuid":(BLOCK,"No reviewed UUID FK serving/complete migration proof; BIGINT cascade evidence does not transfer."),
 "fk_composite":(BLOCK,"Need ordered multi-column match + exact tenant-key target; never split into independent FKs."),
 "fk_delete_cascade_bigint":(OFFLINE,"Reviewed transitive bounded BIGINT DELETE CASCADE only in isolated FK lab."),
 "fk_delete_cascade":(BLOCK,"Need cascading deletes for exact source key type and complete dependency closure."),
 "fk_delete_set_null":(BLOCK,"Need atomic NULL propagation over the declared columns and dependent constraints."),
 "fk_other_actions":(BLOCK,"Need exact ON UPDATE, RESTRICT/SET DEFAULT, match and validation/deferral semantics."),
 "fk_cycle":(BLOCK,"Needs cycle-safe native constraints and load/validation strategy; no topological row-load proof."),
 "btree_basic":(SURFACE,"Known simple baseline key-index shape only; not a claim about runtime PostgreSQL plans."),
 "index_uuid_offline":(OFFLINE,"Native offline UUID primary/unique index only; PostgreSQL operator class and serving remain unqualified."),
 "index_key_parity":(BLOCK,"Constraint-backed index does not match the reviewed one-column baseline/UUID key scope."),
 "index_standalone":(BLOCK,"Need native standalone physical index and DDL/plan qualification."),
 "index_partial":(BLOCK,"Need predicate semantics and atomic membership/unique enforcement, not an unconditional index."),
 "index_order":(BLOCK,"Verify direction/null ordering/index range semantics; no performance inference."),
 "index_expression_or_covering":(BLOCK,"Need expression or included-column index semantics."),
 "index_operator":(BLOCK,"Need exact typed operator-class ordering/equality; no fallback to text/float."),
 "index_immediacy":(BLOCK,"Need actual validity/readiness/nulls-not-distinct/immediate guarantees."),
 "routine":(BLOCK,"Need function/extension execution semantics in the destination dialect."),
 "trigger":(BLOCK,"Need engine-level trigger timing and behavior, not an application comment or best-effort guard."),
 "sequence":(BLOCK,"Preserve type, bounds, ownership, cache, increment, cycle and live position at any future fence."),
 "extension":(BLOCK,"Extension API and semantics require explicit mapping; installed source metadata is not destination parity."),
 "dependency_policy":(OPEN,"Catalog dependency records are not a complete runtime or procedural call graph."),
 "runtime_workload":(OPEN,"Require independent SQL/session/driver/workload inventory and native equivalence."),
 "operational_cutover":(OPEN,"Require independently authorized non-live rehearsal, verified ownership/controls and reversible plan."),
}

TYPES={
 ("pg_catalog","int8","bigint"): "bigint",
 ("pg_catalog","text","text"): "text",
 ("pg_catalog","bool","boolean"): "boolean",
 ("pg_catalog","int4","integer"): "integer_width",
 ("pg_catalog","date","date"): "date",
 ("pg_catalog","jsonb","jsonb"): "jsonb",
 ("pg_catalog","_text","text[]"): "text_array",
 ("pg_catalog","timestamptz","timestamp with time zone"): "timestamptz",
 ("public","citext","public.citext"): "citext",
 ("pg_catalog","uuid","uuid"): "uuid",
 ("pg_catalog","numeric","numeric"): "unconstrained_numeric",
}
DEFAULTS={"none":None,"sequence":"sequence_default","uuid_generator":"uuid_generated_default",
 "current_timestamp":"timestamp_default","date_truncation_expression":"date_trunc_default",
 "boolean_literal":"literal_default","numeric_literal":"literal_default",
 "quoted_literal":"literal_default","other_expression":"unknown_default_expression"}
OPERATORS={("pg_catalog",x) for x in ("bool_ops","date_ops","int4_ops","int8_ops","text_ops","timestamptz_ops","uuid_ops")}
OPERATORS.add(("public","citext_ops"))
BASIC_OPS={("pg_catalog","int8_ops"),("pg_catalog","text_ops")}


class Drift(ValueError):
    pass


def require(ok,where):
    if not ok:
        raise Drift(where)


def exact_keys(obj,keys,where):
    require(type(obj) is dict and set(obj)==keys,where+" has unknown or missing field")


def names(x,where):
    require(type(x) is str and IDENT.fullmatch(x),where+" invalid identifier")
    return x


def cap(add,*features):
    for f in features:
        require(f in CAPS,"unknown capability classification")
        add.add(f)
    return sorted(add)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def canonical(o):
    return json.dumps(o,ensure_ascii=True,allow_nan=False,sort_keys=True,separators=(",",":")).encode("ascii")


def pairs(items):
    o={}
    for k,v in items:
        require(k not in o,"JSON duplicate key")
        o[k]=v
    return o


def archive(path):
    with path.open("rb") as file:
        raw=file.read(LIMIT+1)
    require(len(raw)<=LIMIT and digest(raw)==ARCHIVE_SHA,"archived evidence file digest drift")
    value=json.loads(raw,object_pairs_hook=pairs)
    require(value["result"]=="pass" and value["commit"]==SOURCE and value["tree"]==SOURCE_TREE
            and value["production_database_accessed"] is False and value["cutover_authorized"] is False,
            "wrong evidence provenance")
    cat=value["catalog"]
    require(value["catalog_sha256"]==CATALOG_SHA and digest(canonical(cat))==CATALOG_SHA,
            "decoded catalog digest drift")
    return cat


def data_column(table,c):
    exact_keys(c,COL_KEYS,"column")
    n=names(c["name"],"column")
    kind=(c["type_namespace"],c["type_name"],c["type"])
    require(kind in TYPES and c["type_modifier"]==-1,"unrecognized type, qualifier or typmod")
    require(type(c["nullable"]) is bool and type(c["position"]) is int and c["position"]>0,
            "invalid column position/nullability")
    require(c["collation"] in (None,["pg_catalog","default"]) and
            c["identity"]=="" and c["generated"]=="","unrecognized collation/generation capability")
    require(c["array_dimensions_declared"]==(1 if TYPES[kind]=="text_array" else 0),
            "unrecognized array shape")
    default=c["default_category"]
    require(default in DEFAULTS,"unrecognized default category")
    require((default=="none" and c["default_expression_sha256"] is None) or
            (default!="none" and type(c["default_expression_sha256"]) is str
             and SHA.fullmatch(c["default_expression_sha256"])),"invalid default descriptor")
    code=TYPES[kind]
    res=dict(column=n,position=c["position"],type=c["type"],type_modifier=c["type_modifier"],
             type_namespace=c["type_namespace"],nullable=c["nullable"],collation=c["collation"],
             default_category=default,requires=cap({code},*([DEFAULTS[default]] if DEFAULTS[default] else [])))
    if code=="unconstrained_numeric":
        require((table,n) in NUMERIC_SITES,"unknown unconstrained NUMERIC site")
        res["numeric_policy"]="reject binary float, fixed-decimal substitution, silent narrowing and TEXT-as-SQL-numeric"
    return res


def table_key(table_items,cols,where):
    require(type(cols) is list and cols and len(set(cols))==len(cols)
            and all(c in table_items for c in cols),where+" has invalid ordered columns")
    return [table_items[c] for c in cols]


def relation_graph(nodes,edges):
    """Tarjan SCC plus deterministic parent-first batches of SCCs; not a load order inside a cycle."""
    deps={n:set() for n in nodes}
    for e in edges:
        require(e["child"] in deps and e["parent"] in deps,"FK graph references a missing table")
        deps[e["child"]].add(e["parent"])
    seen={};low={};stack=[];pending=set();scc=[]
    def visit(n):
        low[n]=seen[n]=len(seen)
        stack.append(n);pending.add(n)
        for out in sorted(deps[n]):
            if out not in seen:
                visit(out);low[n]=min(low[n],low[out])
            elif out in pending:
                low[n]=min(low[n],seen[out])
        if low[n]==seen[n]:
            part=[]
            while True:
                x=stack.pop()
                pending.remove(x);part.append(x)
                if x==n: break
            scc.append(tuple(sorted(part)))
    for n in sorted(nodes):
        if n not in seen:visit(n)
    scc=sorted(scc)
    memberships={n:k for k,part in enumerate(scc) for n in part}
    required={i:set() for i in range(len(scc))}
    for n,ds in deps.items():
        i=memberships[n]
        required[i].update(memberships[p] for p in ds if memberships[p]!=i)
    cyclic={i for i,part in enumerate(scc) if len(part)>1 or part[0] in deps[part[0]]}
    remain=set(required);done=set();batch=[]
    while remain:
        ready=sorted(i for i in remain if required[i]<=done)
        require(ready,"condensation graph must be acyclic")
        batch.append(ready);done.update(ready);remain.difference_update(ready)
    summaries=[]
    for i,part in enumerate(scc):
        inside=[e for e in edges if e["child"] in part and e["parent"] in part]
        deletes=Counter(e["on_delete"] for e in inside)
        updates=Counter(e["on_update"] for e in inside)
        blocked=i in cyclic and deletes["CASCADE"]>0
        summaries.append(dict(id=i+1,tables=list(part),cyclic=i in cyclic,
            requires_components=[p+1 for p in sorted(required[i])],namespace="public",
            internal_on_delete=dict(sorted(deletes.items())),internal_on_update=dict(sorted(updates.items())),
            only_internal_delete_no_action=set(deletes)=={"NO ACTION"},
            corrected_offline_cycle_rule_rejects_graph_projection=blocked,
            native_constraint_semantics_qualified=False,
            internal_foreign_keys=sorted(inside,key=lambda e:(e["child"],e["name"]))))
    return dict(components=summaries,
      component_batches_parent_first=[[x+1 for x in layer] for layer in batch],
      cyclic_components=[i+1 for i in sorted(cyclic)],
      self_edges=sorted(n for n,ds in deps.items() if n in ds),
      edge_count=len(edges),matrix_edges=sorted(edges,key=lambda e:(e["child"],e["name"])),
      tenant_composite_edges=sorted((e for e in edges if len(e["child_columns"])>1
         and e["child_columns"][0]==e["parent_columns"][0]=="organization_id"),
         key=lambda e:(e["child"],e["name"])),
      cycle_projection_explanation="The reviewed BIGINT lab rejects an SCC containing an internal DELETE CASCADE edge. Applying that graph rule to the source catalog is structural analysis only; the actual UUID and SET NULL definitions are not admissible there.",
      interpretation="Declared FK dependency shape only. Cycles have no intra-component order; not import approval.")


def constraints(catalog,tablecols):
    result={t:[] for t in tablecols}
    graph=[]
    for c in catalog["constraints"]:
        exact_keys(c,CON_KEYS,"constraint")
        t=c["table"];n=names(c["name"],"constraint")
        require(t in tablecols and c["type"] in {"p","u","c","f"},"unrecognized constraint shape")
        require(not any(x["name"]==n for x in result[t]),"duplicate constraint")
        cols=table_key(tablecols[t],c["columns"],"constraint")
        types=[a["type"] for a in cols]
        k=c["type"]; codes=set()
        if k=="p":
            require(all(not col["nullable"] for col in cols),"unexpected nullable primary key")
            codes.add("pk_composite" if len(cols)>1 else
                      {"bigint":"pk_bigint","uuid":"pk_uuid"}.get(types[0],"pk_other_type"))
        elif k=="u":
            codes.add("unique_composite" if len(cols)>1 else
                      "unique_uuid" if types==["uuid"] else "unique_simple")
        elif k=="c": codes.add("check")
        row=dict(name=n,kind={"p":"primary","u":"unique","c":"check","f":"foreign"}[k],
                 columns=c["columns"],column_types=types,supporting_index=c["supporting_index"],
                 validated=c["validated"],deferrable=c["deferrable"],
                 initially_deferred=c["initially_deferred"],
                 definition_sha256=c["definition_sha256"])
        require(all(type(c[z]) is bool for z in ("validated","deferrable","initially_deferred","no_inherit")),
                "unknown constraint flags")
        if c["deferrable"] or c["initially_deferred"] or not c["validated"]:
            codes.add("fk_other_actions" if k=="f" else "index_immediacy")
        if k=="f":
            f=c["foreign_target"]
            exact_keys(f,{"schema","table","columns"},"referenced identity")
            require(f["schema"]=="public" and f["table"] in tablecols,"unknown FK target")
            parent=table_key(tablecols[f["table"]],f["columns"],"foreign target")
            require(len(parent)==len(cols) and [a["type"] for a in parent]==types,"unrecognized FK typing")
            ac=c["delete_action"];up=c["update_action"];match=c["match"]
            require(ac in ACTIONS and up in ACTIONS and match in {"SIMPLE","FULL","PARTIAL"},
                    "unrecognized FK action or match")
            require(type(c["delete_set_columns"]) is list and set(c["delete_set_columns"])<=set(c["columns"]),
                    "unrecognized FK SET NULL column set")
            if len(cols)>1:codes.add("fk_composite")
            if "uuid" in types:codes.add("fk_uuid")
            if ac=="CASCADE":
                codes.add("fk_delete_cascade_bigint" if types==["bigint"] else "fk_delete_cascade")
            elif ac=="SET NULL":codes.add("fk_delete_set_null")
            elif ac=="NO ACTION" and up=="NO ACTION" and match=="SIMPLE" and types in (["bigint"],["text"]):
                codes.add("fk_simple_restrictive")
            elif ac!="NO ACTION":codes.add("fk_other_actions")
            if up!="NO ACTION" or match!="SIMPLE":codes.add("fk_other_actions")
            require(codes,"unrecognized FK evidence classification")
            row.update(target=f,on_delete=ac,on_update=up,match=match,
                       delete_set_columns=c["delete_set_columns"],
                       bigint_cascade_lab_covers_type_and_arity=(types==["bigint"] and ac=="CASCADE"))
            graph.append(dict(child=t,parent=f["table"],name=n,child_columns=c["columns"],
                              parent_columns=f["columns"],column_types=types,on_delete=ac,on_update=up))
        row["requires"]=cap(codes)
        result[t].append(row)
    for t,rs in result.items():
        require(sum(x["kind"]=="primary" for x in rs)==1,"missing/duplicate primary identity")
    g=relation_graph(tablecols,graph)
    cyclic={t:comp["id"] for comp in g["components"] if comp["cyclic"] for t in comp["tables"]}
    for t,items in result.items():
        for item in items:
            if item["kind"]=="foreign" and t in cyclic and cyclic[t]==cyclic.get(item["target"]["table"]):
                item["requires"]=cap(set(item["requires"]),"fk_cycle")
    return result,g


def indexes(catalog,tablecols,cons):
    result={t:[] for t in tablecols};by_name={}
    for i in catalog["indexes"]:
        exact_keys(i,IDX_KEYS,"index")
        t=i["table"];n=names(i["name"],"index")
        require(t in tablecols and n not in by_name and i["method"]=="btree","unrecognized index topology")
        require(all(type(i[x]) is bool for x in ("primary","unique","nulls_not_distinct","valid","ready",
                                               "immediate","partial","has_expression")),"unrecognized index flags")
        keylen=i["key_columns"];total=i["columns_total"]
        require(type(total) is int and type(keylen) is int and 1<=keylen<=total and
                len(i["columns"])==total and len(i["operator_classes"])==len(i["index_options"])==keylen,
                "unexpected index key/option length")
        idxcols=[]
        for pos,c in enumerate(i["columns"],1):
            exact_keys(c,IDX_COLS,"index column")
            require(c["position"]==pos and c["key"] is (pos<=keylen)
                    and (c["name"] in tablecols[t] or (c["name"] is None and c["expression"] is True)),
                    "unknown index column identity")
            idxcols.append(c["name"])
        require(all(type(x) is list and tuple(x) in OPERATORS for x in i["operator_classes"])
                and all(type(o) is int and 0<=o<=3 for o in i["index_options"]),
                "unrecognized operator class or ordering")
        owned=[x["name"] for x in cons[t] if x["kind"] in {"primary","unique"} and x["supporting_index"]==n]
        features=set()
        ordinary=(keylen==total==1 and not i["partial"] and not i["has_expression"]
                  and i["immediate"] and i["valid"] and i["ready"] and not i["nulls_not_distinct"])
        if not owned:features.add("index_standalone")
        elif ordinary and tuple(i["operator_classes"][0]) in BASIC_OPS:
            features.add("btree_basic")
        elif ordinary and tuple(i["operator_classes"][0])==("pg_catalog","uuid_ops"):
            features.add("index_uuid_offline")
        else:features.add("index_key_parity")
        if i["partial"]:features.add("index_partial")
        if i["has_expression"] or total>keylen:features.add("index_expression_or_covering")
        if any(o!=0 for o in i["index_options"]):features.add("index_order")
        if any(tuple(o) not in BASIC_OPS for o in i["operator_classes"]):features.add("index_operator")
        if not i["valid"] or not i["ready"] or not i["immediate"] or i["nulls_not_distinct"]:
            features.add("index_immediacy")
        row=dict(name=n,method=i["method"],columns=idxcols,key_columns=keylen,unique=i["unique"],
                 primary=i["primary"],operator_classes=i["operator_classes"],
                 order=[dict(direction=("DESC" if o&1 else "ASC"),nulls=("FIRST" if o&2 else "LAST"))
                        for o in i["index_options"]],validated=i["valid"],ready=i["ready"],
                 immediate=i["immediate"],nulls_not_distinct=i["nulls_not_distinct"],
                 partial=i["partial"],has_expression=i["has_expression"],
                 predicate_sha256=i["predicate_sha256"],definition_sha256=i["definition_sha256"],
                 backs_constraints=owned,requires=cap(features))
        result[t].append(row);by_name[n]=(t,row)
    for t,rs in cons.items():
        for co in rs:
            if co["kind"] in {"primary","unique","foreign"}:
                idx=by_name.get(co["supporting_index"])
                parent=co["target"]["table"] if co["kind"]=="foreign" else t
                keys=co["target"]["columns"] if co["kind"]=="foreign" else co["columns"]
                require(idx is not None and idx[0]==parent and idx[1]["unique"] and
                        idx[1]["columns"][:idx[1]["key_columns"]]==keys,
                        "constraint supporting index mismatch")
    return result


def map_catalog(cat):
    exact_keys(cat,SCHEMA_KEYS,"catalog")
    require(cat["catalog_version"]==1 and cat["schema"]=="public" and cat["policies"]==0,
            "unknown catalog format, namespace or security policies")
    require(cat["profile"]==dict(server_version_num=160015,encoding="UTF8",datcollate="C",
       datctype="C",locale_provider="c",database_collation_version=None),"source profile drift")
    require(len(cat["migrations"])==24 and len(set(cat["migrations"]))==24,"migration ledger drift")
    tablecols={}; due=set()
    for t in cat["tables"]:
        exact_keys(t,TABLE_KEYS,"table")
        n=names(t["name"],"table")
        require(n not in tablecols and not (t["partition"] or t["rls"] or t["force_rls"]),
                "duplicate table or unsupported partition/security shape")
        cols={}
        for c in t["columns"]:
            row=data_column(n,c)
            require(row["column"] not in cols,"duplicate column")
            cols[row["column"]]=row
            if row["type"]=="numeric":due.add((n,row["column"]))
        positions=[x["position"] for x in cols.values()]
        require(positions and positions==sorted(set(positions)),"invalid column ordering")
        tablecols[n]=cols
    require(due==NUMERIC_SITES,"effective NUMERIC inventory drift")
    cons,graph=constraints(cat,tablecols)
    idxs=indexes(cat,tablecols,cons)
    seq={t:[] for t in tablecols};triggers={t:[] for t in tablecols}
    func={}
    for f in cat["functions"]:
        exact_keys(f,FUNC_KEYS,"function")
        require(f["name"]=="deny_mutation" and f["arguments"]=="" and f["language"]=="plpgsql"
                and f["return_type"]=="trigger" and not f["security_definer"] and f["name"] not in func,
                "unrecognized application routine")
        func[f["name"]]=dict(f,requires=["routine"])
    for tr in cat["triggers"]:
        exact_keys(tr,TRIG_KEYS,"trigger")
        t=tr["table"]
        require(t in tablecols and tr["function_schema"]=="public" and tr["function"] in func
                and tr["timing"]=="BEFORE" and tr["events"] in (["UPDATE"],["DELETE"]),
                "unrecognized trigger shape")
        triggers[t].append(dict(tr,requires=["routine","trigger"]))
    for s in cat["sequences"]:
        exact_keys(s,SEQ_KEYS,"sequence")
        require(s["type"]=="bigint" and type(s["owned_by"]) is list and len(s["owned_by"])==1,
                "unrecognized sequence ownership")
        t,c,mode=s["owned_by"][0]
        require(t in tablecols and c in tablecols[t] and mode=="a"
                and tablecols[t][c]["default_category"]=="sequence","unexpected sequence binding")
        seq[t].append(dict(s,requires=["sequence"]))
    for rel in cat["relations"]:exact_keys(rel,REL_KEYS,"relation")
    rels=Counter((r["kind"],r["name"]) for r in cat["relations"])
    want=Counter(("r",t) for t in tablecols)
    want.update(("i",i["name"]) for xs in idxs.values() for i in xs)
    want.update(("S",s["name"]) for xs in seq.values() for s in xs)
    require(rels==want and all(r["persistence"]=="p" and not r["partition"] for r in cat["relations"]),
            "unclassified relation in pinned application catalog")
    for e in cat["extensions"]:exact_keys(e,EXT_KEYS,"extension")
    ext={(e["schema"],e["name"],e["version"]) for e in cat["extensions"]}
    require(ext=={("public","citext","1.6"),("public","pgcrypto","1.3"),("pg_catalog","plpgsql","1.0")},
            "unknown extension dependency")
    for d in cat["dependencies"]:exact_keys(d,DEP_KEYS,"dependency")
    require(all(x["dependency_kind"] in {"a","n","i"} for x in cat["dependencies"]),
            "unclassified catalog dependency")
    tables=[]
    for t,cols in sorted(tablecols.items()):
        records=[*cols.values(),*cons[t],*idxs[t],*seq[t],*triggers[t]]
        kinds=sorted({code for row in records for code in row["requires"]})
        tables.append(dict(table=t,source_kind="ledger-not-application-data" if t=="schema_migrations" else "application",
                           columns=list(cols.values()),constraints=cons[t],indexes=idxs[t],sequences=seq[t],
                           triggers=triggers[t],requires=kinds,
                           unresolved_semantic_closure=["dependency_policy","runtime_workload","operational_cutover"],
                           schema_only_static_readiness="not-qualified"))
    return dict(tables=tables,graph=graph,functions=list(func.values()),
                extensions=[dict(e,requires=["extension"]) for e in cat["extensions"]])


def report(cat):
    data=map_catalog(cat)
    table_counts=Counter(c for t in data["tables"] for c in t["requires"])
    fk=data["graph"]["matrix_edges"]
    return dict(format_version=1,verdict="blocked-and-incomplete",scope="archived-empty-catalog-only",
        migration_authorized=False,cutover_authorized=False,serving_qualified_tables=0,
        source_commit=SOURCE,source_tree=SOURCE_TREE,source_evidence_archive_sha256=ARCHIVE_SHA,
        decoded_catalog_sha256=CATALOG_SHA,titan_evidence=EVIDENCE,
        authoritative_gate=dict(path="tools/convergence/schema_gate.py",
           status="separate-authoritative-static-gate-not-evaluated-from-redacted-catalog"),
        capabilities={k:dict(status=v[0],contract=v[1]) for k,v in sorted(CAPS.items())},
        key_facts=dict(application_tables=len(data["tables"])-1,application_and_ledger_tables=len(data["tables"]),
                       observed_pg_depend_edges=len(cat["dependencies"]),
                       fk_key_type_arity=dict(sorted(Counter("+".join(x["column_types"]) for x in fk).items())),
                       fk_count=len(fk),fk_matching_bigint_cascade_type_arity=sum(
                           co.get("bigint_cascade_lab_covers_type_and_arity",False)
                           for t in data["tables"] for co in t["constraints"]),
                       tables_by_prerequisite=dict(sorted(table_counts.items())),
                       unconstrained_numeric=[dict(table=t,column=c,atttypmod=-1) for t,c in sorted(NUMERIC_SITES)]),
        proof_needed=[
            "Independently verify deployed catalog/ownership/drift and effective extensions before any future application path.",
            "Build closed runtime query/transaction/driver/role inventory, including leases, billing precision and tenant constraints.",
            "Implement qualified alternatives for all numeric sites; no precision or scale inference from empty data.",
            "Qualify production-shaped synthetic constraints, DML, storage, typed wire, recovery and authorized rollback before any cutover.",
        ],**data)


def main():
    proc=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    proc.add_argument("archive",type=Path,help="exact committed archive bytes from the catalog rehearsal")
    proc.add_argument("--out",type=Path,help="write new JSON report exclusively; omit for stdout")
    args=proc.parse_args()
    try:
        answer=report(archive(args.archive))
        raw=canonical(answer)+b"\n"
        if args.out:
            with args.out.open("xb") as f:f.write(raw)
            print(json.dumps(dict(verdict=answer["verdict"],report_sha256=digest(raw),
                tables=len(answer["tables"]),qualified=0,cyclic_components=answer["graph"]["cyclic_components"],
                data=answer["key_facts"]),sort_keys=True))
        else:
            sys.stdout.buffer.write(raw)
        raise SystemExit(1)  # Valid map, blocked/incomplete; never signal migration eligibility.
    except (Drift,KeyError,TypeError,ValueError,OSError) as exc:
        # Never echo arbitrary payload values (the archived digest is checked first).
        print(json.dumps(dict(verdict="refused",reason=str(exc) if isinstance(exc,Drift)
                              else "unreadable or invalid prerequisite input",cutover_authorized=False)))
        raise SystemExit(2)


if __name__=="__main__":
    main()
