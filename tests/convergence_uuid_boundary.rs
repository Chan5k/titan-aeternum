//! No server may serve the laboratory UUID dialect.
use serde_json::json;
use std::process::Command;
use tempfile::tempdir;
use titan::tx::Engine;

#[cfg(not(feature = "convergence-uuid-lab"))]
#[test]
fn normal_build_rejects_uuid_commands_and_unknown_snapshot_schema() {
    let dir = tempdir().unwrap();
    let mut e = Engine::open(dir.path()).unwrap();
    let stmt = |s: &str| json!({"type":"sql","sql":s,"params":[]});
    e.apply(1, &stmt("create table baseline (id bigint primary key)")).unwrap().unwrap();
    for (i,s) in [
        "create table disabled (id UUID primary key)",
        "alter table baseline add u UUID",
    ].iter().enumerate() {
        let result = e.apply(i as u64 + 2, &stmt(s)).unwrap();
        assert_eq!(result.unwrap_err(), "unsupported type uuid");
        assert_eq!(e.stats()["catalog"].as_array().unwrap().len(), 1);
        assert_eq!(e.stats()["catalog"][0]["columns"].as_array().unwrap().len(), 1);
    }
    let raw = json!({"tables":{"x":{"cols":[{"name":"id","kind":"Uuid","primary":true,"unique":true,"nullable":false,"reference":null,"default":null}],"rows":{},"unique":{},"serial":0}}});
    let err = serde_json::from_value::<titan::sql::Database>(raw).unwrap_err();
    assert!(err.to_string().contains("unknown variant"),"{err}");
}

#[test]
fn native_binary_configuration_boundary_is_before_storage_or_bind() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("not-created");
    let path = path.to_str().unwrap();
    let bin = env!("CARGO_BIN_EXE_titan");
    let lab = cfg!(feature="convergence-uuid-lab");
    let id = if lab { "1" } else { "invalid-id" };
    for args in [
        vec!["--id",id,"--peers","1=127.0.0.1:9411","--data",path],
        vec!["--id",id,"--peers","1=127.0.0.1:9411,2=127.0.0.1:9412,3=127.0.0.1:9413","--data",path],
        vec!["--invalid-flag",path], vec!["migrate-incremental","--data",path],
    ] {
        let result=Command::new(bin).args(args).output().unwrap();
        assert!(!result.status.success()); assert!(!std::path::Path::new(path).exists());
        assert_eq!(String::from_utf8_lossy(&result.stderr).contains("offline Engine laboratory"),lab);
        if lab {assert_eq!(result.status.code(),Some(78));}
    }
    let help=Command::new(bin).arg("--help").output().unwrap();
    assert_eq!(help.status.success(),!lab);
}

/// Mandatory for two-build qualification; explicit ignore prevents a single
/// default cargo invocation from claiming a cross-artifact comparison.
#[test]
#[ignore = "run twice with a fresh TITAN_UUID_TEST_HANDOFF directory: lab then default"]
fn cross_build_actual_store_and_snapshot() {
    let root=std::env::var_os("TITAN_UUID_TEST_HANDOFF").expect("separate, newly created test workspace required");
    let root=std::path::PathBuf::from(root);
    let path=root.join("engine"); let path_snapshot=root.join("snapshot.bin");
    #[cfg(feature="convergence-uuid-lab")]
    {
        assert!(!path.exists() && !path_snapshot.exists());
        let mut e=Engine::open(&path).unwrap();
        let cmd=|s:&str|json!({"type":"sql","sql":s,"params":[]});
        e.apply(1,&cmd("create table ids (k UUID primary key)")).unwrap().unwrap();
        e.apply(2,&cmd("insert into ids values ('01234567-89ab-cdef-0123-456789abcdef')")).unwrap().unwrap();
        e.checkpoint().unwrap(); std::fs::write(path_snapshot,e.export_snapshot().unwrap()).unwrap();
    }
    #[cfg(not(feature="convergence-uuid-lab"))]
    {
        assert!(path.is_dir() && path_snapshot.is_file());
        let err=Engine::open(path).err().expect("default engine must reject lab store");
        assert!(err.to_string().contains("unknown variant") && err.to_string().contains("Uuid"),"{err}");
        let mut target=Engine::open(root.join("ordinary")).unwrap();
        let before=target.export_snapshot().unwrap();
        let err=target.install_snapshot(2,&std::fs::read(path_snapshot).unwrap()).unwrap_err();
        assert!(err.to_string().contains("unknown variant") && err.to_string().contains("Uuid"),"{err}");
        assert_eq!(target.applied_index(),0);
        assert_eq!(target.export_snapshot().unwrap(),before);
    }
}
