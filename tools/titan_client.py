"""TITAN v1 standard-library client and administrative CLI."""
from __future__ import annotations
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import socket
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
ADDR = "127.0.0.1"
PORT_BASE = int(os.environ.get("TITAN_PORT_BASE", "9590"))
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
_MAX_APPLY_INDEX = (1 << 64) - 1
_GUARDED_ID = re.compile(r"r1\.(0|[1-9][0-9]{0,19})\.[0-9a-f]{32}")

class TitanError(RuntimeError):
    def __init__(self, response: dict):
        self.response = response
        self.code = response.get("code", "UNKNOWN")
        super().__init__(f"{self.code}: {response.get('error', 'request failed')}")


class RequestExpiredError(TitanError):
    """The guard expired, not proof that an earlier attempt did not commit."""
    def __init__(self, response: dict, guarded_request_id: str):
        super().__init__(response)
        self.guarded_request_id = guarded_request_id
        self.args = (str(self) + ". A prior attempt may have committed; reconcile before issuing a new request.",)


class GuardedRequestUncertainError(TimeoutError):
    """No definitive reply. Resubmit only the same durable command and token."""
    def __init__(self, guarded_request_id: str, reason, *, response: dict | None = None):
        self.guarded_request_id = guarded_request_id
        self.response = response
        self.code = response.get("code") if response is not None else None
        super().__init__(f"TITAN outcome may be unknown (guarded id {guarded_request_id}): {reason}. "
                         "Reuse this exact token and SQL/parameters; do not mint a replacement.")


def mint_guarded_request_id(valid_through: int) -> str:
    """Mint once, before submission. Supply an absolute applied index (inclusive).

    Use a recent applied index plus a server-supported allowance, not a TTL, a
    wall clock, or a revision from another cluster. Persist the returned ID and
    the exact SQL/parameters as one operation before sending any request.
    Never call this helper to replace the token of an uncertain operation.
    """
    if type(valid_through) is not int or not 0 <= valid_through <= _MAX_APPLY_INDEX:
        raise ValueError("valid_through must be an unsigned 64-bit apply index")
    return f"r1.{valid_through}.{uuid.uuid4().hex}"


def _validate_guarded_request_id(value: str) -> None:
    match = _GUARDED_ID.fullmatch(value) if isinstance(value, str) else None
    if match is None or int(match[1]) > _MAX_APPLY_INDEX:
        raise ValueError("guarded_request_id must be r1.<absolute u64 apply index>.<32 lowercase hex digits>")


def _sql_error(answer: dict, guarded_request_id: str | None) -> TitanError:
    if guarded_request_id is not None and answer.get("code") == "REQUEST_EXPIRED":
        return RequestExpiredError(answer, guarded_request_id)
    return TitanError(answer)


def token_from_env() -> str:
    token = os.environ.get("TITAN_TOKEN")
    if token: return token
    try:
        for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
            if line.startswith("TITAN_TOKEN="): return line.split("=", 1)[1]
    except FileNotFoundError:
        pass
    raise RuntimeError("No TITAN_TOKEN; start the local cluster first")

class Client:
    def __init__(self, *, token=None, timeout=7.0):
        self.token = token or token_from_env()
        self.timeout = timeout
        self.leader = None

    def request(self, node: int, payload: dict) -> dict:
        if node not in range(1,6): raise ValueError("node must be 1..5")
        packet = json.dumps({**payload,"token": self.token}, ensure_ascii=False, allow_nan=False).encode("utf-8")
        with socket.create_connection((ADDR, PORT_BASE + node), timeout=self.timeout) as connection:
            connection.settimeout(self.timeout)
            connection.sendall(packet + b"\n")
            with connection.makefile("rb") as stream:
                raw = stream.readline(MAX_RESPONSE_BYTES + 1)
            if not raw or len(raw)>MAX_RESPONSE_BYTES or raw[-1:] != b"\n":
                raise OSError("Unterminated or oversized TITAN response")
            response = json.loads(raw)
            if not isinstance(response,dict) or not isinstance(response.get("ok"),bool):
                raise OSError("Invalid TITAN response envelope")
            return response

    def status(self, node: int) -> dict:
        answer = self.request(node, {"type":"status"})
        if not answer["ok"]: raise TitanError(answer)
        return answer["result"]

    def sql(self, sql: str, params=None, *, tx=None, request_id=None, node=None, retry_for=10.0,
            guarded_request_id: str | None = None):
        """Submit SQL; opt in to guarded autocommit with a caller-persisted token.

        Persist the token, SQL, and parameters together before the first send.
        After a lost or uncertain response, retry that same operation verbatim
        with its original token. Expiration can conceal an earlier successful
        commit: reconcile, do not renew or automatically issue a different ID.
        """
        if guarded_request_id is not None:
            if request_id is not None:
                raise ValueError("guarded_request_id and request_id are mutually exclusive")
            if tx is not None:
                raise ValueError("guarded_request_id is for autocommit SQL only")
            _validate_guarded_request_id(guarded_request_id)
        payload = {"type":"sql","sql":sql,"params":[] if params is None else list(params)}
        if guarded_request_id is not None:
            payload["guarded_request_id"] = guarded_request_id
        else:
            payload["request_id"] = request_id or uuid.uuid4().hex
        if tx is not None: payload["tx"] = tx
        if node is not None:
            try:
                answer = self.request(node, payload)
            except (OSError, json.JSONDecodeError) as error:
                if guarded_request_id is not None:
                    raise GuardedRequestUncertainError(guarded_request_id, error) from error
                raise
            if not answer["ok"]:
                if guarded_request_id is not None and answer.get("code") in {"TIMEOUT", "LEADERSHIP_CHANGED"}:
                    raise GuardedRequestUncertainError(guarded_request_id, TitanError(answer), response=answer)
                raise _sql_error(answer, guarded_request_id)
            return answer["result"]
        # Reuse the same payload and ID across nodes after an uncertain result.
        # Neither the bounded legacy dedup window nor the guarded window lasts forever.
        deadline = time.monotonic() + retry_for
        failures = []
        while time.monotonic() < deadline:
            ordered = list(dict.fromkeys([self.leader] + list(range(1,6))))
            for candidate in (n for n in ordered if n in range(1,6)):
                if time.monotonic() >= deadline: break
                try:
                    answer = self.request(candidate,payload)
                except (OSError,json.JSONDecodeError) as error:
                    failures.append(str(error))
                    continue
                if answer["ok"]:
                    self.leader = candidate
                    return answer["result"]
                code = answer.get("code")
                hint = answer.get("leader_id")
                if isinstance(hint,int) and hint in range(1,6): self.leader = hint
                if code not in {"NOT_LEADER","TIMEOUT","BUSY","UNAVAILABLE","LEADERSHIP_CHANGED"}:
                    raise _sql_error(answer, guarded_request_id)
                failures.append(str(code))
            time.sleep(.15)
        if guarded_request_id is not None:
            raise GuardedRequestUncertainError(guarded_request_id, failures[-5:])
        raise TimeoutError(f"TITAN outcome may be unknown (id {payload['request_id']}): {failures[-5:]}")

    def query(self, sql: str, params=None, *, node=None, retry_for=10.0):
        """Explicit quorum-fenced SELECT; no durable receipt or transaction ID."""
        payload={"type":"query","sql":sql,"params":[] if params is None else list(params)}
        retryable={"NOT_LEADER","TIMEOUT","BUSY","UNAVAILABLE","LEADERSHIP_CHANGED"}
        until=time.monotonic()+retry_for
        while time.monotonic()<until:
            order=[node] if node is not None else list(dict.fromkeys([self.leader or 1,*range(1,6)]))
            for voter in order:
                try:
                    answer=self.request(voter,payload)
                except (OSError,json.JSONDecodeError):
                    if node is not None: raise
                    continue
                if answer["ok"]:
                    if answer.get("read_path")!="quorum": raise OSError("Unverified TITAN read path")
                    self.leader=voter
                    return answer["result"]
                hint=answer.get("leader_id")
                if hint in range(1,6):self.leader=hint
                if node is not None or answer.get("code") not in retryable: raise TitanError(answer)
            time.sleep(.025)
        raise TimeoutError("No TITAN quorum read could be confirmed")

    @contextmanager
    def transaction(self):
        tx = uuid.uuid4().hex
        self.sql("BEGIN",tx=tx)
        try:
            yield Transaction(self,tx)
        except BaseException:
            try: self.sql("ROLLBACK",tx=tx)
            except Exception: pass
            raise
        self.sql("COMMIT",tx=tx)

class Transaction:
    def __init__(self, client:Client, tx:str): self.client,self.id=client,tx
    def sql(self, sql, params=None): return self.client.sql(sql,params,tx=self.id)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cmd=parser.add_subparsers(dest="command", required=True)
    query=cmd.add_parser("sql", help="Execute SQL through the leader")
    query.add_argument("statement"); query.add_argument("--params",default="[]")
    query.add_argument("--tx")
    ids = query.add_mutually_exclusive_group()
    ids.add_argument("--request-id")
    ids.add_argument("--guarded-request-id", help="Persist this autocommit token and the exact SQL/parameters; reuse on retries")
    fast=cmd.add_parser("read",help="Run a quorum-fenced SELECT without a Raft log append")
    fast.add_argument("statement");fast.add_argument("--params",default="[]")
    stat=cmd.add_parser("status", help="Read node status"); stat.add_argument("--node",type=int)
    part=cmd.add_parser("partition", help="Toggle only an internal TITAN peer link"); part.add_argument("node",type=int); part.add_argument("peer",type=int)
    part.add_argument("setting",choices=["block","restore"])
    checkpoint=cmd.add_parser("checkpoint",help="Checkpoint one TITAN replica")
    checkpoint.add_argument("node",type=int)
    replay=cmd.add_parser("replay",help="Replay a deterministic simulation seed")
    replay.add_argument("node",type=int); replay.add_argument("seed",type=int)
    args=parser.parse_args()
    client=Client()
    if args.command=="sql":
        params=json.loads(args.params)
        if not isinstance(params,list): parser.error("--params must contain a JSON array")
        result=client.sql(args.statement,params,tx=args.tx,request_id=args.request_id,
                          guarded_request_id=args.guarded_request_id)
    elif args.command=="read":
        params=json.loads(args.params)
        if not isinstance(params,list):parser.error("--params must contain a JSON array")
        result=client.query(args.statement,params)
    elif args.command=="status":
        result=[client.status(node) for node in range(1,6)] if args.node is None else client.status(args.node)
    elif args.command=="partition":
        result=client.request(args.node, {"type":"partition","peer":args.peer,"blocked":args.setting=="block"})
    elif args.command=="checkpoint":
        result=client.request(args.node, {"type":"checkpoint"})
    else:
        result=client.request(args.node, {"type":"replay","seed":args.seed})
    if isinstance(result,dict) and result.get("ok") is False: raise TitanError(result)
    print(json.dumps(result,indent=2,ensure_ascii=False))

if __name__=="__main__": main()
