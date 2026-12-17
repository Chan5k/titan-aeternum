#!/usr/bin/env python3
"""Pure test-only verification of an authoritative synthetic queue reversal plan."""
import argparse
from dataclasses import dataclass
from enum import Enum
import hashlib
import json
from pathlib import Path
import re
import sys

import queue_handoff_fixture as q
from snapshot_integrity import atom, encode, identity, pack

ARCHIVE_SHA="8f3213caf7eda15f462c51ca9404833e5466e9980a9ad5a5a29ab044b2472146"
SOURCE_ROWS_SHA="e27d247a9fd39e101229c39b6a19c8f3766d96974b97e3b3cde77ab562a24268"
SOURCE_SCHEMA_SHA="ea8b7c62ce51f720e1b094650f32b2f5e56ca5fc1dd04f2cec8ed44206ba210b"
OLD_TRIAL_SHA="a98941b57971b109d31b1d0fc38a34ce38dbea6b6fc2765aee08a68487a8d69d"
BASE_INDEX=8
SYNTHETIC_EPOCH=1
MAX_RECEIPTS=16
MAX_ARCHIVE=16*1024
RECEIPT_ID=re.compile(r"[0-9a-f]{32}",re.ASCII)
SHA256=re.compile(r"[0-9a-f]{64}",re.ASCII)
ROW=tuple[int,str,str|None,int,str|None]
ROWS=tuple[ROW,...]


class Code(Enum):
    ARCHIVE_DRIFT="archive-drift"
    SEAL_DRIFT="seal-drift"
    TYPES="untyped-or-unexpected-synthetic-rows"
    AUTHORITY="unrecognized-authority-or-boundary"
    UNPROVEN="unproven-target-write-or-missing-witness"
    GAP="missing-or-unexpected-target-sequence"
    DUPLICATE="duplicate-receipt-or-sequence"
    BODY="receipt-body-or-independent-commit-mismatch"
    DIVERGENT="divergent-source-target-or-holder"
    TRANSITION="unsupported-synthetic-row-transition"


class Refused(ValueError):
    def __init__(self,code:Code):
        super().__init__(code.value)
        self.code=code


def need(ok,code):
    if not ok: raise Refused(code)


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def hash_bound(domain,value):
    return sha(domain+atom(pack(value)))


def pinned_schema():
    return q.column_schema(dict(encoding="UTF8",collation="C",
       objects=[[q.TABLE,"r","p"],[q.TABLE+"_pkey","i","p"]],columns=q.COLDEF,
       plain_columns=True,constraints=[["p",False,False,True,[1]]],
       pk=True,plain_table=True,inherits=False))


def typed(rows:ROWS)->ROWS:
    need(type(rows) is tuple and len(rows)==len(q.SEED)
         and all(type(r) is tuple and len(r)==len(q.COLS) for r in rows),Code.TYPES)
    try:
        cleaned=q.typed_rows([list(r) for r in rows],pg=False)
    except (q.Refusal,TypeError):
        raise Refused(Code.TYPES) from None
    need([r[0] for r in cleaned]==[r[0] for r in q.SEED],Code.TYPES)
    return tuple(tuple(r) for r in cleaned)


def typed_row(row:ROW)->ROW:
    need(type(row) is tuple and len(row)==len(q.COLS),Code.TYPES)
    try:
        cleaned=q.typed_rows([list(row)],pg=False)
    except (q.Refusal,TypeError):
        raise Refused(Code.TYPES) from None
    need(cleaned[0][0] in {r[0] for r in q.SEED},Code.TYPES)
    return tuple(cleaned[0])


def row_manifest(rows:ROWS):
    """Same canonical v1 framing as snapshot_integrity, CPU-only bounded 6 rows."""
    rows=typed(rows)
    schema=pinned_schema(); table=schema["tables"][0]; cols=table["columns"]
    schema_hash=sha(pack(schema))
    idx={c["name"]:i for i,c in enumerate(cols)}
    indexed=[]
    for k,s,o,e,f in rows:
        values=[encode(c,v) for c,v in zip(cols,(str(k),s,o,str(e),f))]
        key=identity(values,cols,idx,table["primary_key"])
        indexed.append((key,hashlib.sha256(pack(values)).digest()))
    h=hashlib.sha256(b"bastion.snapshot/v1\x00"+atom(schema_hash.encode())+atom(pack(("public",q.TABLE))))
    for key,dat in sorted(indexed):
        h.update(atom(key)+dat)
    h.update(len(rows).to_bytes(8,"big"))
    return dict(schema_sha256=schema_hash,rows_sha256=h.hexdigest(),row_count=len(rows),
                schema="public",table=q.TABLE)


def archive_bytes(path:Path):
    with path.open("rb") as f:
        blob=f.read(MAX_ARCHIVE+1)
    need(len(blob)<=MAX_ARCHIVE and sha(blob)==ARCHIVE_SHA,Code.ARCHIVE_DRIFT)
    return blob


@dataclass(frozen=True)
class Seal:
    source_evidence: str
    schema_digest: str
    source_rows_digest: str
    import_rows_digest: str
    import_index: int
    native_binary: str
    schema_ddl: str
    scope: str


BASE_ROWS=tuple(tuple(r) for r in q.SEED)


def check_seal(seal:Seal):
    need(type(seal) is Seal and seal.source_evidence==ARCHIVE_SHA
         and seal.schema_digest==SOURCE_SCHEMA_SHA
         and seal.source_rows_digest==SOURCE_ROWS_SHA==seal.import_rows_digest
         and type(seal.import_index) is int and seal.import_index==BASE_INDEX
         and seal.native_binary==q.native.BINARY_SHA and seal.schema_ddl==sha(q.CREATE.encode()),Code.SEAL_DRIFT)
    want=hash_bound(b"TITAN/synthetic-reversal-source-and-import/v1\x00",
      [ARCHIVE_SHA,SOURCE_SCHEMA_SHA,SOURCE_ROWS_SHA,SOURCE_ROWS_SHA,BASE_INDEX,
       q.native.BINARY_SHA,sha(q.CREATE.encode())])
    need(want==seal.scope and row_manifest(BASE_ROWS)["rows_sha256"]==SOURCE_ROWS_SHA,Code.SEAL_DRIFT)


@dataclass(frozen=True)
class PriorRejection:
    source_seal: Seal
    source_authority_ever_switched: bool
    disposable_trial_rows_digest: str
    target_application_acknowledgements: int
    action: str="verify-rejected-pre-authority-trial-only"
    execute_authorized: bool=False
    restore_authorized: bool=False


def verify_prior(blob:bytes)->PriorRejection:
    need(type(blob) is bytes and len(blob)<=MAX_ARCHIVE and sha(blob)==ARCHIVE_SHA,Code.ARCHIVE_DRIFT)
    item=json.loads(blob)
    want=row_manifest(BASE_ROWS)
    need(item["result"]=="pass" and item["authority"]=="postgresql-throughout"
         and item["route_enabled"] is False and item["cutover_authorized"] is False
         and item["production_data"] is False and item["target_application_acknowledgements"]==0
         and item["discarded_only_disposable_trial"] is True
         and item["promotion"]["promote"] is False and item["no_post_cutover_rollback_claim"] is True
         and item["phases"]==[x.value for x in q.Phase],Code.AUTHORITY)
    need(item["source_before"]==item["source_frozen"]==item["native_shadow"]==item["source_after"]==want
         and want["schema_sha256"]==SOURCE_SCHEMA_SHA and want["rows_sha256"]==SOURCE_ROWS_SHA
         and item["native_trial"]["rows_sha256"]==OLD_TRIAL_SHA!=SOURCE_ROWS_SHA,Code.SEAL_DRIFT)
    seal=Seal(ARCHIVE_SHA,SOURCE_SCHEMA_SHA,SOURCE_ROWS_SHA,SOURCE_ROWS_SHA,item["native_shadow_index"],
              item["titan_binary_sha256"],item["ddl_sha256"],
              hash_bound(b"TITAN/synthetic-reversal-source-and-import/v1\x00",
                 [ARCHIVE_SHA,SOURCE_SCHEMA_SHA,SOURCE_ROWS_SHA,SOURCE_ROWS_SHA,item["native_shadow_index"],
                  item["titan_binary_sha256"],item["ddl_sha256"]]))
    check_seal(seal)
    return PriorRejection(seal,False,OLD_TRIAL_SHA,0)


@dataclass(frozen=True)
class AuthorityPins:
    namespace: str
    source_observer: str
    target_route: str
    receipt_authority: str
    target_commit_observer: str


def hypothetical_pins(seal:Seal)->AuthorityPins:
    """Distinct, domain-bound synthetic roles; not real authentication or a production trust store."""
    check_seal(seal)
    namespace=hash_bound(b"TITAN/hypothetical-reversal-epoch/v1\x00",[seal.scope,SYNTHETIC_EPOCH])
    def pin(role):
        return hash_bound(b"TITAN/hypothetical-reversal-authority/v1\x00",[namespace,role])
    return AuthorityPins(namespace,pin("source-observer"),pin("target-route"),
                         pin("immutable-receipt-authority"),pin("independent-target-commit-observer"))


class Event(Enum):
    SOURCE_FROZEN="source-frozen-no-routed-writes"
    TARGET_OPENED="target-only-authority-opened"
    TARGET_FROZEN="target-closed-before-reconciliation"


@dataclass(frozen=True)
class Boundary:
    event: Event
    authority: str
    anchor: int


@dataclass(frozen=True)
class Window:
    scope: str
    epoch: int
    pins: AuthorityPins
    events: tuple[Boundary,...]
    target_term: int


@dataclass(frozen=True)
class FrozenSource:
    scope: str
    authority: str
    observed_after_target_barrier: int
    schema_digest: str
    rows: ROWS
    rows_digest: str


@dataclass(frozen=True)
class CommitEntry:
    index: int
    term: int
    receipt_id: str
    receipt_body_hash: str


@dataclass(frozen=True)
class FrozenTarget:
    scope: str
    observer_authority: str
    native_binary: str
    committed_index: int
    applied_index: int
    independent_quorum_read_index: int
    schema_digest: str
    commits: tuple[CommitEntry,...]
    rows: ROWS
    rows_digest: str


class Operation(Enum):
    CLAIM="claim"
    REPLACE="replace-known-holder-no-ttl"
    COMPLETE="complete"


class Response(Enum):
    ACKNOWLEDGED="target-committed-response-acknowledged"
    DELIVERED_UNKNOWN="target-committed-response-delivery-unknown"


@dataclass(frozen=True)
class Receipt:
    scope: str
    issuer: str
    term: int
    index: int
    request_id: str
    operation: Operation
    before: ROW
    after: ROW
    response: Response


def receipt_hash(r:Receipt)->str:
    need(type(r) is Receipt and type(r.operation) is Operation and type(r.response) is Response
         and type(r.scope) is str and SHA256.fullmatch(r.scope)
         and type(r.issuer) is str and SHA256.fullmatch(r.issuer)
         and type(r.index) is int and 1<=r.index<1<<64 and type(r.term) is int and 1<=r.term<1<<64
         and type(r.request_id) is str and RECEIPT_ID.fullmatch(r.request_id),Code.BODY)
    typed_row(r.before);typed_row(r.after)
    return hash_bound(b"TITAN/synthetic-authoritative-receipt/v1\x00",
       [r.scope,r.issuer,r.term,r.index,r.request_id,r.operation.value,r.before,r.after,r.response.value])


@dataclass(frozen=True)
class ReplayProposal:
    original_index: int
    original_request_id: str
    original_receipt_hash: str
    operation: str
    before: ROW
    after: ROW
    originally_acknowledged: bool


@dataclass(frozen=True)
class ReversalProposal:
    scope: str
    frozen_source_rows_digest: str
    expected_source_after_reconciliation_digest: str
    durable_target_close_index: int
    immutable_receipt_authority: str
    independent_commit_observer: str
    forward_ordered_proposals: tuple[ReplayProposal,...]
    action: str="hypothetical-reconciliation-review-only"
    execute_authorized: bool=False
    restore_authorized: bool=False


def check_transition(r:Receipt):
    old,new=r.before,r.after
    need(type(old) is tuple and type(new) is tuple and len(old)==5 and len(new)==5 and
         new[0]==old[0],Code.TRANSITION)
    if r.operation is Operation.CLAIM:
        ok=(old[1]=="queued" and new[1]=="running" and new[3]==old[3]+1)
    elif r.operation is Operation.REPLACE:
        ok=(old[1]==new[1]=="running" and new[3]==old[3]+1 and
            new[2]!=old[2] and new[4]!=old[4])
    elif r.operation is Operation.COMPLETE:
        ok=(old[1]=="running" and new[1] in ("succeeded","failed") and new[3]==old[3])
    else:
        ok=False
    need(ok,Code.TRANSITION)


def check_boundaries(seal,window,source,target,receipts):
    check_seal(seal)
    pins=hypothetical_pins(seal)
    need(type(window) is Window and window.scope==seal.scope and type(window.epoch) is int
         and window.epoch==SYNTHETIC_EPOCH and type(window.target_term) is int and 1<=window.target_term<1<<64
         and window.pins==pins,Code.AUTHORITY)
    need(type(target) is FrozenTarget and target.scope==pins.namespace
         and target.observer_authority==pins.target_commit_observer
         and target.native_binary==seal.native_binary and type(target.committed_index) is int,
         Code.UNPROVEN)
    end=target.committed_index
    need(type(target.applied_index) is int and type(target.independent_quorum_read_index) is int
         and target.applied_index==end==target.independent_quorum_read_index,Code.UNPROVEN)
    need(type(window.events) is tuple and all(type(b) is Boundary and type(b.anchor) is int
         for b in window.events),Code.AUTHORITY)
    need(window.events==(Boundary(Event.SOURCE_FROZEN,pins.source_observer,seal.import_index),
                         Boundary(Event.TARGET_OPENED,pins.target_route,seal.import_index),
                         Boundary(Event.TARGET_FROZEN,pins.target_route,end)),Code.AUTHORITY)
    need(type(source) is FrozenSource and source.scope==pins.namespace
         and source.authority==pins.source_observer and type(source.observed_after_target_barrier) is int
         and source.observed_after_target_barrier==end,Code.AUTHORITY)
    # Check the still-frozen physical source before producing even a proposed write.
    need(source.schema_digest==seal.schema_digest==target.schema_digest,Code.SEAL_DRIFT)
    need(typed(source.rows)==BASE_ROWS and source.rows_digest==seal.source_rows_digest
         and row_manifest(source.rows)["rows_sha256"]==seal.source_rows_digest,Code.DIVERGENT)
    need(type(receipts) is tuple and type(target.commits) is tuple and
         1<=end-seal.import_index<=MAX_RECEIPTS and len(receipts)<=MAX_RECEIPTS
         and len(target.commits)<=MAX_RECEIPTS,Code.UNPROVEN)
    need(len(receipts)==len(target.commits)==end-seal.import_index,Code.GAP)
    return pins


def build_proposal(seal:Seal,window:Window,source:FrozenSource,target:FrozenTarget,
                   receipts:tuple[Receipt,...])->ReversalProposal:
    """Offline hypothesis only; independent witness authenticity/coverage must be established elsewhere."""
    pins=check_boundaries(seal,window,source,target,receipts)
    working=dict((r[0],r) for r in source.rows)
    proposed=[]
    seen=set(); seen_indexes=set(); observer_ids=set();observer_indexes=set()
    for pos,(r,w) in enumerate(zip(receipts,target.commits),seal.import_index+1):
        need(type(r) is Receipt and type(w) is CommitEntry,Code.UNPROVEN)
        need(r.scope==pins.namespace and r.issuer==pins.receipt_authority,Code.AUTHORITY)
        need(type(r.request_id) is str and RECEIPT_ID.fullmatch(r.request_id)
             and type(w.receipt_id) is str and RECEIPT_ID.fullmatch(w.receipt_id)
             and type(w.receipt_body_hash) is str and SHA256.fullmatch(w.receipt_body_hash),Code.BODY)
        need(type(r.index) is int and type(w.index) is int and
             type(r.term) is int and type(w.term) is int,Code.GAP)
        need(r.request_id not in seen and r.index not in seen_indexes and
             w.receipt_id not in observer_ids and w.index not in observer_indexes,Code.DUPLICATE)
        need(r.index==pos and w.index==pos and r.term==window.target_term==w.term,Code.GAP)
        leaf=receipt_hash(r)
        need(r.request_id==w.receipt_id and leaf==w.receipt_body_hash,Code.BODY)
        check_transition(r)
        need(r.before[0] in working and working[r.before[0]]==r.before,Code.DIVERGENT)
        # Revalidate the exact scalar/domain shape, including bool-vs-int, after each mutation.
        staged=tuple(working[k] if k!=r.after[0] else r.after for k in sorted(working))
        typed(staged)
        working[r.after[0]]=r.after
        proposed.append(ReplayProposal(r.index,r.request_id,leaf,r.operation.value,r.before,r.after,
                                        r.response is Response.ACKNOWLEDGED))
        seen.add(r.request_id);seen_indexes.add(r.index)
        observer_ids.add(w.receipt_id);observer_indexes.add(w.index)
    expected=tuple(working[k] for k in sorted(working))
    need(typed(target.rows)==expected and
         row_manifest(expected)["rows_sha256"]==target.rows_digest,Code.DIVERGENT)
    return ReversalProposal(pins.namespace,source.rows_digest,target.rows_digest,
                            target.committed_index,pins.receipt_authority,
                            pins.target_commit_observer,tuple(proposed))


def main():
    arg=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    arg.add_argument("historical_archive",type=Path,help="exact generated queue handoff evidence")
    args=arg.parse_args()
    try:
        old=verify_prior(archive_bytes(args.historical_archive))
        print(json.dumps(dict(status=old.action,cutover_occurred=False,execute_authorized=False,
          restore_authorized=False,target_application_acknowledgements=old.target_application_acknowledgements,
          sealed_source_rows_sha256=old.source_seal.source_rows_digest,
          disposable_trial_rows_sha256=old.disposable_trial_rows_digest,
          hypothetical_post_authority_plan_not_executed=True),sort_keys=True))
    except (OSError,ValueError) as err:
        code=err.code.value if isinstance(err,Refused) else Code.ARCHIVE_DRIFT.value
        print(json.dumps(dict(status="refused",reason=code,execute_authorized=False,restore_authorized=False)))
        raise SystemExit(2)


if __name__=="__main__":
    main()
