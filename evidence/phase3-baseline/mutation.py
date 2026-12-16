"""Mutation canaries: only Rust library tests, only a new temporary source copy.
Run from an isolated checkout of ba92e13 with the release test artifacts available.
A compile error, panic outside the targeted test, or skipped test does not count.
"""
from pathlib import Path
import tempfile, shutil, subprocess, hashlib, json, os

def require(test, desc):
    if not test: raise RuntimeError(desc)

root=Path.cwd()
cases=[
    ("src/raft.rs", "let majority = members.len() / 2 + 1;", "let majority = members.len() / 2;",
     "raft::tests::duplicate_votes_cannot_elect_and_minority_cannot_commit"),
    ("src/raft.rs", "&& self.stable.term_at(quorum) == Some(self.stable.current_term)",
     "&& self.stable.term_at(quorum).is_some()",
     "raft::tests::old_term_quorum_is_not_a_commit_and_out_of_order_rejections_do_not_rewind_match"),
    ("src/tx.rs", "if s.snapshot != self.version {","if false {",
     "tx::tests::lost_update_conflict_is_durable_and_retry_resnapshots"),
]
with tempfile.TemporaryDirectory(prefix='titan-baseline-mutants-') as tmp:
    mutant=Path(tmp)
    for path in ('Cargo.toml','Cargo.lock'):
        shutil.copy2(root/path,mutant/path)
    shutil.copytree(root/'src',mutant/'src')
    if (root/'target/release').is_dir():
        shutil.copytree(root/'target/release',mutant/'target/release')
    env=dict(os.environ,CARGO_TARGET_DIR=str(mutant/'target'),CARGO_BUILD_JOBS="2")
    for path, old, new, name in cases:
        target=mutant/path
        original=target.read_bytes()
        require(original.count(old.encode())==1,'mutation prefix changed')
        variant=original.replace(old.encode(),new.encode())
        for defect,content in [(False,original),(True,variant)]:
            if target.read_bytes()!=content:
                target.write_bytes(content)
            r=subprocess.run(['cargo','test','--locked','--offline','--release','--lib',name,'--','--exact'],cwd=mutant,env=env,stdout=subprocess.PIPE, stderr=subprocess.STDOUT,text=True,timeout=420)
            print(json.dumps({'test':name,'source_sha256':hashlib.sha256(content).hexdigest(),
                  'mutation': [old,new] if defect else None, 'code':r.returncode, 'log':r.stdout.replace(str(mutant),'<isolated tree>')}),flush=True)
            correct_exit=(r.returncode==101 if defect else r.returncode==0)
            require(correct_exit and ('test '+name+' ... '+('FAILED' if defect else 'ok')) in r.stdout,'invalid canary outcome')
            if defect: require("panicked" in r.stdout and '0 passed; 1 failed' in r.stdout,'failure not attributable to test')
        target.write_bytes(original)
        require((root/path).read_bytes()==original, 'baseline changed')

