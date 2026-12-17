"""Synthetic unit controls for the separate real native resumption harness."""
from pathlib import Path
import tempfile
import unittest
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"convergence"))
import resume_fixture as R

SEED=R.native.SEED
RUN="owned-test"


class TestResume(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.files=R.PrivateFiles(self.root).__enter__()
        self.addCleanup(self.files.__exit__,None,None,None)
        self.schema=R.expected_schema()
        self.rows=R.native.corpus(SEED)
        R.freeze(self.files,RUN,SEED,self.schema,self.rows)
        self.state,self.seal=R.frozen(self.files,RUN,SEED)
        self.cp=R.cursor(self.state,self.seal,4,6,1)
        self.files.save("checkpoint.json",self.cp)

    def test_owner_modes_and_integrity(self):
        self.assertEqual(self.root.stat().st_mode&0o777,0o700)
        for f in ["frozen.json","checkpoint.json"]:
            self.assertEqual((self.root/f).stat().st_mode&0o777,0o600)
        self.assertEqual(R.load_cursor(self.files,self.state,self.seal),self.cp)

    def test_false_mode_and_symlink_not_read(self):
        f=self.root/"checkpoint.json"
        f.chmod(0o644)
        with self.assertRaises(R.Refused):self.files.load("checkpoint.json")
        f.unlink()
        f.symlink_to(self.root/"frozen.json")
        with self.assertRaises(OSError):self.files.load("checkpoint.json")

    def test_corrupt_envelope_rejects(self):
        f=self.root/"checkpoint.json"
        f.write_bytes(f.read_bytes().replace(b'"acknowledged":4',b'"acknowledged":5',1))
        with self.assertRaisesRegex(R.Refused,"digest"):self.files.load("checkpoint.json")
        f.write_text('{"body":{},"body":{},"sha256":"x"}\n')
        with self.assertRaisesRegex(R.Refused,"duplicate"):self.files.load("checkpoint.json")

    def test_rehashed_source_content_drift_is_still_refused(self):
        for changed in ("rows","schema","ddl_sha256"):
            state,_=R.frozen(self.files,RUN,SEED)
            if changed=="rows":state["rows"][0][1]="changed"
            if changed=="schema":state["schema"]["tables"][0]["columns"][1]["nullable"]=True
            if changed=="ddl_sha256":state["ddl_sha256"]="0"*64
            self.files.save("frozen.json",state)
            with self.assertRaisesRegex(R.Refused,"pinned frozen"):R.frozen(self.files,RUN,SEED)
            R.freeze(self.files,RUN,SEED,self.schema,self.rows)

    def test_checkpoint_links_source_and_validates_ack_count(self):
        for patch in [dict(seal="b"*64),dict(run="unowned"),dict(acknowledged=True),
                      dict(acknowledged=48,index=2),dict(prefix=None)]:
            self.files.save("checkpoint.json",dict(self.cp,**patch))
            with self.assertRaises(R.Refused):R.load_cursor(self.files,self.state,self.seal)

    def test_inflight_remains_on_disk_and_no_resume_requests(self):
        seen=[]
        def missing(req):
            seen.append(req)
            raise OSError("no bytes came back")
        with self.assertRaises(R.native.Uncertain):
            R.advance(self.files,missing,self.state,self.seal,self.cp,5)
        self.assertEqual(len(seen),1)
        self.assertEqual(seen[0]["params"],self.rows[4])
        raw,_=self.files.load("checkpoint.json")
        self.assertEqual((raw["phase"],raw["acknowledged"],raw["next_key"]),
                         ("row-inflight",4,self.rows[4][0]))
        with self.assertRaisesRegex(R.Refused,"uncertain"):
            R.resumed(self.files,seen.append,RUN,SEED,8,2)
        self.assertEqual(len(seen),1)

    def test_ddl_intent_cannot_resume(self):
        self.files.save("checkpoint.json",R.cursor(self.state,self.seal,0,1,1,"ddl-inflight"))
        with self.assertRaisesRegex(R.Refused,"uncertain"):
            R.load_cursor(self.files,self.state,self.seal)

    def replies(self,idx=7,term=2,catalog=None,rows=None,path="quorum"):
        catalog=catalog if catalog is not None else [
            {"name":R.native.TABLE,"columns":R.CATALOG_COLUMNS,"rows":4}
        ]
        rows=rows if rows is not None else self.rows[:4]
        return {
            "status":{"ok":True,"result":{"id":1,"role":"leader","term":term,
                      "applied_index":idx,"commit_index":idx,"catalog":catalog}},
            "query":{"ok":True,"index":idx,"read_path":path,"result":{"columns":R.native.COLS,"rows":rows}},
        }

    def test_reads_authoritative_prefix_and_uses_checkpoint_counter(self):
        calls=[]
        replies=self.replies()
        def sender(req):
            calls.append(req["type"])
            return replies[req["type"]]
        _,_,cp=R.resumed(self.files,sender,RUN,SEED,7,2)
        self.assertEqual(calls,["status","query"])
        self.assertEqual((cp["acknowledged"],cp["index"],cp["term"]),(4,7,2))

    def test_native_data_schema_and_index_disagree(self):
        cases=[(self.replies(catalog=[]),7,2,"catalog"),
               (self.replies(rows=[[self.rows[0][0],"wrong"],*self.rows[1:4]]),7,2,"key/value"),
               (self.replies(path="local"),7,2,"authoritative"),
               (self.replies(idx=8),8,2,"unexpected entries"),
               (self.replies(term=3),7,3,"unexpected entries")]
        for responses,index,term,fragment in cases:
            calls=[]
            def sender(req):
                calls.append(req["type"])
                return responses[req["type"]]
            with self.assertRaisesRegex(R.Refused,fragment):
                R.resumed(self.files,sender,RUN,SEED,index,term)
            self.assertNotIn("sql",calls)


if __name__=="__main__":
    unittest.main()
