//! Explicit experimental one-voter local launcher. Ordinary TITAN remains a
//! stub when the common lab typing is compiled, even if this feature is on.
pub(crate) mod protocol;
#[cfg(target_os = "linux")]
mod admission;
#[cfg(target_os = "linux")]
mod service;

#[cfg(not(target_os = "linux"))]
pub fn run_cli() -> std::io::Result<()> {
    Err(std::io::Error::new(std::io::ErrorKind::Unsupported,
        "typed one-voter custody and serving require native Linux ext-family storage"))
}

#[cfg(target_os = "linux")]
pub fn run_cli() -> std::io::Result<()> {
    use std::{ffi::OsStr, io, path::Path};
    let usage = || io::Error::new(io::ErrorKind::InvalidInput,
        "usage: titan-typed-lab init|verify|serve --vault PATH --slot NAME --cluster UUIDv4 --volume UUIDv4 --artifact-sha256 HEX");
    let argv: Vec<_> = std::env::args_os().skip(1).collect();
    let [op,vf,vault,sf,slot,cf,cluster,iflag,volume,af,artifact] = argv.as_slice() else { return Err(usage()) };
    if vf != OsStr::new("--vault") || sf != OsStr::new("--slot") ||
        cf != OsStr::new("--cluster") || iflag != OsStr::new("--volume") || af != OsStr::new("--artifact-sha256")
    {
        return Err(usage());
    }
    let op=op.to_str().ok_or_else(usage)?;
    if !matches!(op,"init"|"verify"|"serve") {return Err(usage())}
    let adopted=admission::Adopted::checked(
        slot.to_str().ok_or_else(usage)?.to_owned(),
        cluster.to_str().ok_or_else(usage)?.to_owned(),
        volume.to_str().ok_or_else(usage)?.to_owned(),
        artifact.to_str().ok_or_else(usage)?.to_owned(),
    )?;
    adopted.verify_running_binary()?;
    // Before any filesystem work and before creating any threads. Native
    // Store files inherit this private mask. No environment-driven alternate
    // feature/transport/maintenance paths are consulted.
    let _ = rustix::process::umask(rustix::fs::Mode::from_bits_truncate(0o077));
    let vault=Path::new(vault);
    match op {
        "init" => service::init(vault,adopted),
        "verify" => service::verify(vault,adopted),
        "serve" => service::serve(vault,adopted),
        _ => unreachable!(),
    }
}
