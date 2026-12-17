//! Native preflight only. No test in this file calls serve or binds a socket.
#![cfg(all(target_os="linux", feature="convergence-typed-one-voter-lab"))]
use serde_json::{json, Value};
use sha2::{Digest,Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path,PathBuf};
use std::process::{Command,Output};
use tempfile::{Builder,TempDir};
use titan::storage::Store;

const CL:&str="10000000-0000-4000-8000-000000000001";
const VOL:&str="20000000-0000-4000-8000-000000000002";
const WRONG:&str="30000000-0000-4000-8000-000000000003";
const SLOT:&str="wallet-lab";
const JOURNAL:&[u8]=b"raft/state/1";
const ENGINE:&[u8]=b"tx/state/typed-one-voter-v1";

struct Fixture { dir:TempDir, artifact:String }
impl Fixture {
    fn new() -> Self {
        let home=std::env::var_os("HOME").expect("local Linux fixture home");
        let dir=Builder::new().prefix("typed-adm-").tempdir_in(home).unwrap();
        fs::set_permissions(dir.path(),fs::Permissions::from_mode(0o700)).unwrap();
        let executable=env!("CARGO_BIN_EXE_titan-typed-lab");
        let artifact=format!("{:x}",Sha256::digest(fs::read(executable).unwrap()));
        Self {dir,artifact}
    }
    fn root(&self)->PathBuf {self.dir.path().join(SLOT)}
    fn call(&self,op:&str,cluster:&str,volume:&str,artifact:&str)->Output {
        // Admitted production action is intentionally absent from this harness.
        assert!(matches!(op,"init"|"verify"));
        Command::new(env!("CARGO_BIN_EXE_titan-typed-lab"))
            .arg(op).arg("--vault").arg(self.dir.path())
            .args(["--slot",SLOT,"--cluster",cluster,"--volume",volume,"--artifact-sha256",artifact])
            .output().unwrap()
    }
    fn init(&self)->Value {
        let r=self.call("init",CL,VOL,&self.artifact);
        assert!(r.status.success(),"{:?}",r);
        serde_json::from_slice(&r.stdout).unwrap()
    }
    fn verify(&self)->Output {self.call("verify",CL,VOL,&self.artifact)}
    fn refuses_unchanged(&self,want:&str) {
        let before=inventory(self.dir.path());
        let r=self.verify();
        assert!(!r.status.success(),"{r:?}");
        assert!(String::from_utf8_lossy(&r.stderr).contains(want),"{r:?}");
        assert_eq!(inventory(self.dir.path()),before);
    }
}

type FileFact=(u64,u64,u32,u64,i64,i64,String);
fn inventory(root:&Path)->BTreeMap<PathBuf,FileFact> {
    fn see(root:&Path,now:&Path, facts:&mut BTreeMap<PathBuf,FileFact>) {
        for entry in fs::read_dir(now).unwrap() {
            let path=entry.unwrap().path();
            let m=fs::symlink_metadata(&path).unwrap();
            let content=if m.is_file() {format!("{:x}",Sha256::digest(fs::read(&path).unwrap()))}
            else if m.file_type().is_symlink() {format!("{:?}",fs::read_link(&path).unwrap())}
            else {String::new()};
            facts.insert(path.strip_prefix(root).unwrap().to_owned(),
                (m.dev(),m.ino(),m.mode(),m.len(),m.mtime(),m.mtime_nsec(),content));
            if m.is_dir(){see(root,&path,facts);}
        }
    }
    let mut m=BTreeMap::new(); see(root,root,&mut m); m
}

#[test]
fn fresh_actual_markers_and_read_only_verification() {
    let f=Fixture::new();
    let data=f.init();
    assert_eq!(data["committed"],0);
    let r=f.verify();
    assert!(r.status.success(),"{r:?}");
    assert_eq!(serde_json::from_slice::<Value>(&r.stdout).unwrap(),json!({
        "verified":true,"scope":data["scope"],"committed":0,"applied":0
    }));
    assert!(!f.root().join("typed.ready.next").exists());
    assert_eq!(fs::read_dir(f.root().join("run")).unwrap().count(),0);
    {
        let j=Store::open(f.root().join("raft")).unwrap();
        let h:Value=serde_json::from_slice(&j.get(JOURNAL).unwrap()).unwrap();
        assert_eq!(h["version"],3);
        assert_eq!(h["lab_scope"],data["scope"]);
    }
    {
        let e=Store::open(f.root().join("engine")).unwrap();
        let marker:Value=serde_json::from_slice(&e.get(ENGINE).unwrap()).unwrap();
        assert_eq!(marker["scope"],data["scope"]);
        assert_eq!(e.prefix(b"tx/state/").unwrap().len(),1);
    }
    // Ordinary open rejects the selector even at an empty logical state.
    // No claim that an ordinary/legacy open is physically write-free.
    assert!(titan::tx::Engine::open(f.root().join("engine")).err().unwrap().to_string()
        .contains("unsupported transaction metadata version"));
}

#[test]
fn init_never_adopts_existing_legacy_or_failed_partial_volume() {
    let f=Fixture::new();
    f.refuses_unchanged("No such file");
    fs::create_dir(f.root()).unwrap();
    fs::set_permissions(f.root(),fs::Permissions::from_mode(0o700)).unwrap();
    let before=inventory(f.dir.path());
    let partial=f.call("init",CL,VOL,&f.artifact);
    assert!(!partial.status.success(),"{partial:?}");
    assert_eq!(inventory(f.dir.path()),before);
    f.refuses_unchanged("No such file");
    let g=Fixture::new(); g.init();
    fs::remove_file(g.root().join("typed.ready")).unwrap();
    g.refuses_unchanged("No such file");
}

#[test]
fn expected_binary_cluster_volume_and_lock_are_independent() {
    let f=Fixture::new(); f.init();
    let before=inventory(f.dir.path());
    for (cluster,volume,artifact,want) in [
        (WRONG,VOL,f.artifact.as_str(),"record does not match"),
        (CL,WRONG,f.artifact.as_str(),"record does not match"),
        (CL,VOL,"0000000000000000000000000000000000000000000000000000000000000000","artifact does not match"),
    ] {
        let bad=f.call("verify",cluster,volume,artifact);
        assert!(!bad.status.success() && String::from_utf8_lossy(&bad.stderr).contains(want),"{bad:?}");
        assert_eq!(inventory(f.dir.path()),before);
    }
    let lock=File::open(f.root().join("node.lock")).unwrap();
    lock.try_lock().unwrap();
    f.refuses_unchanged("custody lock unavailable");
}

#[test]
fn tampered_owner_permissions_or_foreign_socket_shape_are_never_adopted() {
    let f=Fixture::new(); f.init();
    let run=f.root().join("run");
    let unknown=run.join("sock-0000000000000001.sock");
    fs::write(&unknown,b"synthetic stand-in, not a socket").unwrap();
    f.refuses_unchanged("unknown or non-owned typed lab socket");
    fs::remove_file(&unknown).unwrap();
    let e=f.root().join("engine");
    fs::set_permissions(&e,fs::Permissions::from_mode(0o755)).unwrap();
    f.refuses_unchanged("mode-0700");
    fs::set_permissions(&e,fs::Permissions::from_mode(0o700)).unwrap();
    let moved=f.root().join("real-engine");
    fs::rename(&e,&moved).unwrap();
    symlink(&moved,&e).unwrap();
    let before=inventory(f.dir.path());
    assert!(!f.verify().status.success());
    assert_eq!(inventory(f.dir.path()),before);
}

#[test]
fn readonly_probe_rejects_actual_wrong_native_journal_header_and_selector() {
    let f=Fixture::new(); f.init();
    {
        let mut j=Store::open(f.root().join("raft")).unwrap();
        let mut header:Value=serde_json::from_slice(&j.get(JOURNAL).unwrap()).unwrap();
        header["version"]=json!(2);
        j.apply(&[(JOURNAL.to_vec(),Some(serde_json::to_vec(&header).unwrap()))]).unwrap();
    }
    f.refuses_unchanged("native Journal header scope or bounds mismatch");
    let g=Fixture::new(); g.init();
    {
        let mut e=Store::open(g.root().join("engine")).unwrap();
        let marker:Value=serde_json::from_slice(&e.get(ENGINE).unwrap()).unwrap();
        e.apply(&[(ENGINE.to_vec(),None),(b"tx/state/1".to_vec(),Some(serde_json::to_vec(&marker["state"]).unwrap()))]).unwrap();
    }
    g.refuses_unchanged("Engine selector is absent or incompatible");
}

#[test]
fn readonly_probe_does_not_trim_a_valid_uncommitted_torn_tail() {
    let f=Fixture::new(); f.init();
    let journal_wal=f.root().join("raft").join("titan.wal");
    let mut log=OpenOptions::new().append(true).open(journal_wal).unwrap();
    log.write_all(b"TW").unwrap();
    log.sync_all().unwrap();
    let before=inventory(f.dir.path());
    let r=f.verify();
    assert!(r.status.success(),"{r:?}");
    assert_eq!(inventory(f.dir.path()),before,"a read-only preflight never trims or re-fences");
}

#[test]
fn readonly_probe_rejects_wrong_volume_entry_and_unexpected_noop_before_repairs() {
    #[derive(serde::Serialize)]
    struct Header {
        version:u8, id:u64, members:Vec<u64>, term:u64, vote:Option<u64>, committed:u64,
        length:u64, snapshot:Option<Value>, lab_scope:String,
    }
    fn key(i:u64)->Vec<u8> {
        let mut k=b"raft/log/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        k
    }
    for (second,want) in [
        (json!({"format":"titan/typed-one-voter/log/v1","scope":"different valid profile identity",
            "command":{"type":"sql","sql":"INSERT INTO synthetic VALUES (DECIMAL('1'))","params":[]}}),
            "Journal entry format or volume scope mismatch"),
        (Value::Null,"unexpected election no-op"),
    ] {
        let f=Fixture::new();
        let data=f.init();
        {
            let mut j=Store::open(f.root().join("raft")).unwrap();
            let header=Header {version:3,id:1,members:vec![1],term:1,vote:Some(1),committed:2,
                length:2,snapshot:None,lab_scope:data["scope"].as_str().unwrap().into()};
            let first=titan::raft::Entry {term:1,command:Value::Null};
            let second=titan::raft::Entry {term:1,command:second};
            j.apply(&[(JOURNAL.to_vec(),Some(serde_json::to_vec(&header).unwrap())),
                (key(1),Some(serde_json::to_vec(&first).unwrap())),
                (key(2),Some(serde_json::to_vec(&second).unwrap())),
            ]).unwrap();
        }
        let mut log=OpenOptions::new().append(true).open(f.root().join("raft/titan.wal")).unwrap();
        log.write_all(b"TW").unwrap();
        log.sync_all().unwrap();
        f.refuses_unchanged(want);
    }
}

#[test]
fn guarded_verify_accepts_lag_and_refuses_inconsistent_suffix_or_inventory_without_recovery() {
    #[derive(serde::Serialize)]
    struct Header {
        version:u8, id:u64, members:Vec<u64>, term:u64, vote:Option<u64>, committed:u64,
        length:u64, snapshot:Option<Value>, lab_scope:String,
    }
    fn key(i:u64)->Vec<u8> {
        let mut k=b"raft/log/".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        k
    }
    let f=Fixture::new();
    let data=f.init();
    let scope=data["scope"].as_str().unwrap();
    let mut store=Store::open(f.root().join("raft")).unwrap();
    let h=Header {version:3,id:1,members:vec![1],term:1,vote:Some(1),committed:2,
        length:2,snapshot:None,lab_scope:scope.into()};
    let first=titan::raft::Entry {term:1,command:Value::Null};
    let entry=|sql:&str| titan::raft::Entry {term:1,command:json!({
        "format":"titan/typed-one-voter/log/v1","scope":scope,
        "command":{"type":"sql","sql":sql,"params":[]}
    })};
    let create="CREATE TABLE wallet (id BIGINT PRIMARY KEY, bal NUMERIC(38,12))";
    store.apply(&[(JOURNAL.to_vec(),Some(serde_json::to_vec(&h).unwrap())),
        (key(1),Some(serde_json::to_vec(&first).unwrap())),
        (key(2),Some(serde_json::to_vec(&entry(create)).unwrap()))]).unwrap();
    let before=inventory(f.dir.path());
    let out=f.verify();
    assert!(out.status.success(),"{out:?}");
    assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(),json!({
        "verified":true,"scope":scope,"committed":2,"applied":0
    }));
    assert_eq!(inventory(f.dir.path()),before);
    store.apply(&[(key(2),Some(serde_json::to_vec(&entry("DELETE FROM no_table")).unwrap()))]).unwrap();
    drop(store);
    f.refuses_unchanged("committed Journal command 2 is invalid");

    let o=Fixture::new();
    o.init();
    let mut engine=Store::open(o.root().join("engine")).unwrap();
    engine.apply(&[(b"tx/image/99".to_vec(),Some(b"orphan image".to_vec()))]).unwrap();
    drop(engine);
    o.refuses_unchanged("Engine contains an extra logical key");
}
