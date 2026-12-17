#!/usr/bin/env python3
"""Ownership/teardown/schema regression and one bounded native loopback failure."""
from pathlib import Path
from types import SimpleNamespace
import argparse
import gzip
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SOURCE_ROOT = Path(os.environ.get(
    "TITAN_RETENTION_TEST_SOURCE", str(Path(__file__).resolve().parent / "source")
)).resolve(strict=True)
sys.path.insert(0,str(SOURCE_ROOT/"tools/ascension/blackout/raft"))
import failure_evidence as f
import soak_raft as d
import single


def trace(out):
    with gzip.open(out/"events.jsonl.gz","rt") as source:
        return list(map(json.loads,source))


def mode(path):
    return stat.S_IMODE(path.stat().st_mode)


class HarnessTests(unittest.TestCase):
    def run_case(self, root, kind, preserve):
        out=root/"out"
        args=SimpleNamespace(out=out,voters=5,preserve_failed_voters=preserve,seed=778381)
        tracked=[]
        class Cluster:
            ports={i:0 for i in range(1,6)}
            def dispose(self):
                # Deliberately inefficient dummy: finalizer must still reap every owned handle.
                pass
        def factory(work, children):
            (work/"voter-1").mkdir()
            (work/"voter-1"/"synthetic.state").write_bytes(b"fixture bytes")
            (work/"voter-1.log").write_text("must not be copied")
            p=subprocess.Popen([sys.executable,"-c","import time; time.sleep(20)"],stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            tracked.append(p)
            children.append(p)
            return Cluster()
        class Campaign(d.Replicated):
            def __init__(self,args,c,sink,workers):
                self.args,self.c,self.sink,self.workers=args,c,sink,workers
                self.term,self.index,self.leader,self.phase=2,22,1,"load"
                self.seq=self.batch=self.nonce=0
                self.unresolved_guarded,self.unscreened_guarded=[],0
                self.expected={1:[0,"t1"]}
            def call(self,item):
                label,request=item
                if kind=="redirect":
                    reply=dict(ok=False,code="NOT_LEADER",term=3,leader_id=4)
                    outcome="rejected"
                elif kind=="ambiguous":
                    reply=dict(ok=False,code="TIMEOUT",term=2,index=23)
                    outcome="ambiguous"
                else:
                    reply=dict(ok=True,term=2,index=22,read_path="quorum",result={"rows":[[0,"t1"]]})
                    outcome="ack"
                return dict(label=label,voter=1,request=request,start_ns=1,end_ns=2,
                            outcome=outcome,response=reply)
            def run(self):
                if kind=="ambiguous":
                    self.one("add",self.tagged(single.ADD,7,1))
                else:
                    self.one("point",single.query(single.POINT,1))
                self.emit("complete")
        try:
            if kind=="ok":
                d.drive_fixture(args,factory,Campaign)
            else:
                exception=f.StrictRedirect if kind=="redirect" else RuntimeError
                with self.assertRaises(exception):
                    d.drive_fixture(args,factory,Campaign)
            self.assertEqual(len(tracked),1)
            self.assertIsNotNone(tracked[0].poll())
            self.assertFalse(any(out.glob("voters-*")))
            return out,trace(out)
        finally:
            for proc in tracked:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)

    def test_strict_redirect_fails_without_keyerror_and_never_completes(self):
        with tempfile.TemporaryDirectory() as work:
            out,records=self.run_case(Path(work),"redirect",False)
            self.assertEqual([x["kind"] for x in records],["op","availability","failure"])
            avail=records[1]
            self.assertEqual((avail["evidence"],avail["observed_term"],avail["observed_leader"],avail["index_present"]),
                             ("higher_term_redirect",3,4,False))
            self.assertEqual(records[-1]["error"],"StrictRedirect")
            self.assertFalse((out/"private-failed-voters").exists())

    def test_failed_opt_in_preserves_only_private_capped_voter_data_and_guard(self):
        with tempfile.TemporaryDirectory() as work:
            out,records=self.run_case(Path(work),"ambiguous",True)
            saved=out/"private-failed-voters"
            self.assertEqual((saved/"voter-1"/"synthetic.state").read_bytes(),b"fixture bytes")
            self.assertFalse((saved/"voter-1.log").exists())
            self.assertEqual(mode(saved),0o700)
            self.assertEqual(mode(saved/"voter-1"),0o700)
            self.assertEqual(mode(saved/"voter-1"/"synthetic.state"),0o600)
            metadata=out/"private-unresolved-guarded.json"
            self.assertEqual(mode(metadata),0o600)
            self.assertTrue(json.loads(metadata.read_text())["synthetic"])
            entry=json.loads(metadata.read_text())["requests"][0]
            self.assertEqual(entry["request"],records[0]["request"])
            self.assertEqual(entry["observed_index"],23)
            self.assertEqual(entry["disposition"],"unresolved")
            self.assertEqual(json.loads((saved/"RETENTION.json").read_text())["missing_voters"],[2,3,4,5])

    def test_success_opt_in_always_disposes(self):
        with tempfile.TemporaryDirectory() as work:
            out,records=self.run_case(Path(work),"ok",True)
            self.assertEqual(records[-1]["kind"],"complete")
            self.assertEqual(sorted(x.name for x in out.iterdir()),["events.jsonl.gz"])

    def test_refuses_links_hardlinks_caps_and_arbitrary_request_fields(self):
        with tempfile.TemporaryDirectory() as work:
            work=Path(work)
            tmp=work/"voters-fixture"
            (tmp/"voter-1").mkdir(parents=True,mode=0o700)
            tmp.chmod(0o700)
            target=work/"sentinel"
            target.write_bytes(b"fixture only")
            alias=tmp/"voter-1"/"alias"
            alias.symlink_to(target)
            with self.assertRaises(ValueError):
                f.retain_private_voters(tmp,work,(1,))
            alias.unlink()
            os.link(target,alias)
            with self.assertRaises(ValueError):
                f.retain_private_voters(tmp,work,(1,))
            alias.unlink()
            alias.write_bytes(b"bounded fixture")
            with self.assertRaises(ValueError):
                f.retain_private_voters(tmp,work,(1,),byte_cap=1)
            self.assertFalse((work/"private-failed-voters").exists())
            self.assertEqual(target.read_bytes(),b"fixture only")
            request={"type":"sql","sql":single.ADD,"params":[7,1],
                     "guarded_request_id":f"r1.54.{778381:016x}{1:016x}"}
            self.assertEqual(f.synthetic_request(request,778381,1),request)
            self.assertIsNone(f.synthetic_request({**request,"token":"synthetic sentinel"},778381,1))
            self.assertIsNone(f.synthetic_request({**request,"params":[True,1]},778381,1))
            self.assertIsNone(f.synthetic_request(request,43,1))

    def test_unreaped_work_is_not_archived_or_removed(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)
            tmp=root/"voters-owned"
            tmp.mkdir(mode=0o700)
            class Unconfirmed:
                def poll(self):
                    return None
                def kill(self):
                    raise PermissionError
            result=f.finalize_work(tmp,root,(1,),None,[Unconfirmed()],failed=True,preserve=True)
            self.assertEqual(result["state"],"teardown_unconfirmed_work_quarantined")
            self.assertTrue(tmp.exists())
            self.assertFalse((root/"private-failed-voters").exists())


    def test_streamed_cap_is_combined_and_removes_incomplete_destination(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)
            tmp=root/"voters-capped"
            tmp.mkdir(mode=0o700)
            source=tmp/"voter-1"
            source.mkdir(mode=0o700)
            (source/"one").write_bytes(b"abcd")
            (source/"two").write_bytes(b"efgh")
            with self.assertRaisesRegex(ValueError, "actual streamed fixture byte cap"):
                f.retain_private_voters(tmp,root,(1,),byte_cap=7)
            self.assertFalse((root/"private-failed-voters").exists())
            self.assertEqual((source/"one").read_bytes()+(source/"two").read_bytes(),b"abcdefgh")

    def test_final_reverification_rejects_stale_file_metadata(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)
            tmp=root/"voters-metadata"
            tmp.mkdir(mode=0o700)
            source=tmp/"voter-1"
            source.mkdir(mode=0o700)
            file=source/"fixture-data"
            file.write_bytes(b"first")
            previous=f._signature(file.stat())
            # Sequentially change the bytes; test stale inventory, never races.
            file.write_bytes(b"later-state")
            with f._private_out(root) as parent, f._dir_at(parent,tmp.name,private=True) as owned, \
                 f._dir_at(owned,source.name,private=True) as data:
                inventory={():f._signature(os.fstat(data)),("fixture-data",):previous}
                with self.assertRaisesRegex(ValueError, "source file changed since copy"):
                    f._verify_tree(data,(),inventory)

    def test_unsupported_platform_quarantines_without_copy_or_removal(self):
        with tempfile.TemporaryDirectory() as work:
            root=Path(work)
            tmp=root/"voters-own"
            tmp.mkdir(mode=0o700)
            with mock.patch.object(f,"_safe_platform",return_value=False):
                with self.assertRaisesRegex(ValueError,"unsupported"):
                    f.retain_private_voters(tmp,root,(1,))
                result=f.finalize_work(tmp,root,(1,),None,[],failed=True,preserve=True)
            self.assertEqual(result["state"],"unsupported_platform_work_quarantined")
            self.assertTrue(tmp.exists())
            self.assertFalse((root/"private-failed-voters").exists())


def native(probed_binary, source):
    sys.path.insert(0,str(source/"tests"))
    from velocity_pipeline_live import Cluster, launch
    tracked=[]
    class NativeCampaign(d.Replicated):
        def run(self):
            self.leader,self.index=self.c.initialize()
            self.term=self.c.status(self.leader)["term"]
            self.phase="load"
            self.one("add",self.tagged(single.ADD,7,1))
            raise AssertionError("calibrated failure did not happen")
    def factory(work,children):
        class Lab(Cluster):
            def start(self,i):
                launch(self,i,TITAN_RAFT_PIPELINE="1",TITAN_CHECKPOINT_MODE="background",
                       TITAN_LAB_JOURNAL_PROBE="4:1200")
                children.append(self.processes[i])
                tracked.append(self.processes[i])
        return Lab(probed_binary,work,size=5,tls=False,pipeline=True)

    # Any retained data is only a disposable temporary test output, removed
    # after checking it and the exact synthetic metadata below.
    with tempfile.TemporaryDirectory(prefix="blackout-retention-native-") as root:
        out=Path(root)/"out"
        args=SimpleNamespace(out=out,voters=5,preserve_failed_voters=True,seed=778382,
                             tests_dir=source/"tests",binary=probed_binary)
        observed=None
        try:
            d.drive_fixture(args,factory,NativeCampaign)
        except RuntimeError as err:
            observed=str(err)
        check=lambda ok, msg: None if ok else (_ for _ in ()).throw(AssertionError(msg))
        check(observed=="ambiguous batch 1","native fixture didn't abort on expected ambiguity")
        rows=trace(out)
        pending=json.loads((out/"private-unresolved-guarded.json").read_text())["requests"]
        disposition=json.loads((out/"private-retention-disposition.json").read_text())
        data=out/"private-failed-voters"
        check(len(tracked)==5 and all(proc.poll() is not None for proc in tracked),"not all children reaped")
        check(disposition["retained_voters"]==[1,2,3,4,5],"failed data was incomplete")
        check(len(pending)==1 and pending[0]["observed_index"]==4 and pending[0]["request"]==rows[0]["request"],
              "exact synthetic guard evidence missing")
        check(all((data/f"voter-{i}"/"raft").is_dir() and (data/f"voter-{i}"/"engine").is_dir() for i in range(1,6)),
              "actual Raft and Engine byte stores missing")
        check(not any(out.glob("voters-*")) and rows[-1]["kind"]=="failure","gate or default temp cleanup drift")
        check(mode(data)==0o700 and all(mode(p)==(0o700 if p.is_dir() else 0o600) for p in data.rglob("*")),
              "retained data not owner-only")
        print(json.dumps({"strict_failure":observed,"observed_guarded_requests":len(pending),
                          "guard_evidence_sha256":single.digest(out/"private-unresolved-guarded.json"),
                          "confirmed_stopped":len(tracked),"retained_voters":disposition["retained_voters"],
                          "retained_bytes":disposition["bytes"],"retained_files":disposition["files"],
                          "complete":False,"auto_retry":False,"native_binary_sha256":single.digest(probed_binary),
                          "test_fixture_disposal":"owned temporary output removed by the test"},sort_keys=True))


if __name__=="__main__":
    if "--native-binary" in sys.argv:
        p=argparse.ArgumentParser(description=__doc__)
        p.add_argument("--native-binary",type=Path,required=True)
        p.add_argument("--native-source",type=Path,required=True)
        a=p.parse_args()
        native(a.native_binary.resolve(strict=True),a.native_source.resolve(strict=True))
    else:
        unittest.main(verbosity=2)

