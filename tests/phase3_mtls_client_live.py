"""Fresh three-node private TLS lab; uses no real profiles or system services."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "sdk" / "python"), str(ROOT / "tools")]
from titan_mtls import Client, TrustError, Rejected
from phase2_tls import issue_certs, ephemeral_endpoints


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def run(binary, root):
    certs = issue_certs(root)
    nodes = ephemeral_endpoints()
    peers = ",".join(f"{n}={h}:{p}" for n, (h, p) in nodes.items())
    roles = ("admin", "writer", "reader")
    secrets_by_role = {role: secrets.token_hex(32) for role in (*roles, "peer")}
    for role in roles:
        token = root / (role + ".token")
        token.write_text(secrets_by_role[role] + "\n",encoding="ascii")
        token.chmod(0o600)
    config = {k:v for k,v in os.environ.items() if k in {"PATH","LANG","LC_ALL","TMPDIR"}}
    config.update(TITAN_TOKEN=secrets_by_role["admin"],TITAN_PEER_TOKEN=secrets_by_role["peer"],
                  TITAN_READER_TOKEN=secrets_by_role["reader"],TITAN_WRITER_TOKEN=secrets_by_role["writer"],
                  TITAN_READER_TABLES='["ledger"]',TITAN_WRITER_TABLES='["ledger"]',
                  TITAN_REQUIRE_TLS="1",TITAN_TLS_CA=str(root / "ca.pem"),
                  TITAN_TLS_PEER_PINS=json.dumps({n:certs[n] for n in nodes}),
                  TITAN_TLS_ROLE_PINS=json.dumps({r:certs[r] for r in roles}))
    def profile(n,role,**override):
        host,port = nodes[n]
        values = {"endpoint":{"address": host,"port":port,"server_name":host,
                               "leaf_sha256":certs[n],**override},
                  "ca":"ca.pem","cert":role+".pem","key":role+".key","token_file":role+".token"}
        file = root / f"{n}-{role}.json"
        file.write_text(json.dumps(values),encoding="utf-8")
        return file

    def client(n, role="admin", **override):
        return Client.from_profile(profile(n,role,**override),timeout=4.0)

    children = {}
    def start(n):
        env = {**config,"TITAN_TLS_CERT":str(root/(n+".pem")),"TITAN_TLS_KEY":str(root/(n+".key"))}
        with (root / f"node-{n}.log").open("ab") as log:
            children[n]=subprocess.Popen([binary,"--id",n,"--peers",peers,
                                         "--data",str(root / f"data-{n}")],
                                         env=env,cwd=root,stdout=log,stderr=subprocess.STDOUT)

    def stop(n):
        p = children.pop(n)
        if p.poll() is None:
            p.kill()
        p.wait(timeout=8)

    def agree():
        deadline=time.monotonic()+15
        while time.monotonic()<deadline:
            check(all(p.poll() is None for p in children.values()),"unexpected voter exit")
            try:
                status={n:client(n).status()["result"] for n in children}
                leaders=[n for n,s in status.items() if s["role"]=="leader"]
                if len(leaders)==1 and all(s["leader_id"]==int(leaders[0]) for s in status.values()):
                    check(all(s["security"]["transport"]=="mutual_tls" for s in status.values()),
                          "transport drift")
                    return leaders[0]
            except ConnectionRefusedError:
                pass
            time.sleep(.075)
        raise TimeoutError("leader did not converge")

    rejects=[]
    try:
        for n in nodes:
            start(n)
        first=agree()
        connection=client(first)
        connection.sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)")
        writer=client(first,"writer")
        writer.sql("BEGIN",tx="testtx")
        writer.sql("INSERT INTO ledger VALUES (?,?)",[1,42],tx="testtx")
        writer.sql("COMMIT",tx="testtx")
        for _ in range(2):
            writer.sql("UPDATE ledger SET balance=balance+1 WHERE id=1",request_id="retained-1")
        query="SELECT id,balance FROM ledger WHERE id=?"
        reader=client(first,"reader")
        before=reader.query(query,[1])
        check(before["result"]["rows"]==[[1,43]],"unexpected row before failover")
        for failure,expected,kwargs in [
            ("wrong_leaf",TrustError,{"leaf_sha256":next(certs[n] for n in nodes if n!=first)}),
            ("wrong_san",ssl.SSLCertVerificationError,{"server_name":"unrelated.invalid"}),
        ]:
            try:
                client(first,"reader",**kwargs).query(query,[1])
            except expected:
                rejects.append(failure)
            else:
                raise AssertionError(failure+" accepted")
        # A correct supplied pin must not bypass the CA verification step.
        other=root/"other"
        other.mkdir()
        issue_certs(other)
        f=profile(first,"reader")
        cfg=json.loads(f.read_text(encoding="utf-8"))
        cfg["ca"]="other/ca.pem"
        f.write_text(json.dumps(cfg),encoding="utf-8")
        try:
            Client.from_profile(f).query(query,[1])
        except ssl.SSLCertVerificationError:
            rejects.append("untrusted_ca_with_correct_pin")
        else:
            raise AssertionError("incorrect CA accepted")
        try:
            reader.sql("UPDATE ledger SET balance=0 WHERE id=1")
        except Rejected as e:
            check(e.code=="UNAUTHORIZED","unexpected ACL response")
            rejects.append("reader_mutation")
        else:
            raise AssertionError("role mismatch accepted")
        stop(first)
        replacement=agree()
        check(first!=replacement,"leader did not change")
        result=client(replacement,"reader").query(query,[1])
        check(result["result"]["rows"]==[[1,43]],"unexpected row after failover")
        cli=[sys.executable,"-B",str(ROOT / "sdk/python/titan_mtls.py"),"--profile",
             str(profile(replacement,"reader"))]
        proc=subprocess.run(cli,capture_output=True,timeout=10,input=b"SELECT id,balance FROM ledger")
        check(proc.returncode==0 and json.loads(proc.stdout)["result"]["rows"]==[[1,43]],"CLI failed")
        check(not any(t.encode() in proc.stdout + proc.stderr for t in secrets_by_role.values()),"credential in CLI")
        denied=subprocess.run(cli,capture_output=True,timeout=10,input=b"UPDATE ledger SET balance=0")
        check(denied.returncode==2 and not denied.stdout and b"UNAUTHORIZED" in denied.stderr,
              "CLI non-read was not rejected by the database")
        rejects.append("cli_mutation")
        start(first)
        rejoined=agree()
        observed=client(rejoined,"reader").query(query,[1])
        check(observed["result"]["rows"]==[[1,43]],"unexpected row after rejoin")
        return {"sha256":hashlib.sha256(binary.read_bytes()).hexdigest(),
                "sdk_sha256":hashlib.sha256((ROOT/"sdk/python/titan_mtls.py").read_bytes()).hexdigest(),
                "voters":3,"python":sys.version.split()[0],"openssl":ssl.OPENSSL_VERSION,
                "leader":first,"successor":replacement,"after_rejoin":rejoined,
                "rejections":rejects,"verified_rows":observed["result"]["rows"],
                "read_paths":[r["read_path"] for r in (before,result,observed)],
                "terms":[r["term"] for r in (before,result,observed)],"cli_exit":proc.returncode}
    finally:
        for n in list(children):
            stop(n)


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--binary",required=True,type=Path)
    args=ap.parse_args()
    with tempfile.TemporaryDirectory(prefix="titan-phase3-sdk-") as work:
        print(json.dumps(run(args.binary.resolve(strict=True), Path(work)),indent=2))
