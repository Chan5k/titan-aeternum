//! Fixed synthetic typed UUID cascade; no user-supplied paths or SQL.
#[cfg(feature="convergence-typed-sql-lab")]
#[path="../tests/convergence_typed_fk_support/mod.rs"]
mod convergence_typed_fk_support;

#[cfg(feature="convergence-typed-sql-lab")]
fn main() {
    assert_eq!(std::env::args_os().count(),1);
    let dir=tempfile::tempdir().unwrap();
    let result=convergence_typed_fk_support::run_schedule(&dir.path().join("engine"));
    println!("{}",serde_json::to_string(&result).unwrap());
}

#[cfg(not(feature="convergence-typed-sql-lab"))]
fn main() -> std::process::ExitCode { std::process::ExitCode::from(78) }
