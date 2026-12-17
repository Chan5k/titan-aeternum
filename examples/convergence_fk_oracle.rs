//! Emit bounded native experiment observations for the PG16 comparator.
#[cfg(feature="convergence-fk-lab")]
#[path="../tests/convergence_fk_support/mod.rs"]
mod convergence_fk_support;

#[cfg(feature="convergence-fk-lab")]
fn main() {
    assert_eq!(std::env::args_os().count(),1,"fixture accepts no paths or inputs");
    let tmp=tempfile::tempdir().expect("private temporary native fixture");
    let result=convergence_fk_support::run_schedule(&tmp.path().join("engine"));
    println!("{}",serde_json::to_string(&result).unwrap());
}

#[cfg(not(feature="convergence-fk-lab"))]
fn main() -> std::process::ExitCode {
    eprintln!("Build the offline fixture with --features convergence-fk-lab");
    std::process::ExitCode::from(78)
}
