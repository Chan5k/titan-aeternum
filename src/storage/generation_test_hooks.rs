//! Native harness only. A private, process-local test directory replaces
//! network controls. No checks, flags or delays exist in a normal build.
use std::{fs, io, path::PathBuf, thread, time::Duration};

fn test_dir() -> Option<PathBuf> {
    std::env::var_os("TITAN_CHECKPOINT_TEST_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

pub(super) fn fail_if_set(marker: &str) -> io::Result<()> {
    if let Some(dir) = test_dir() {
        if dir.join(marker).try_exists()? {
            return Err(io::Error::other(format!("injected checkpoint {marker}")));
        }
    }
    Ok(())
}

pub(super) fn pause(hold: &str, ack: &str, check: impl Fn() -> io::Result<()>) -> io::Result<()> {
    pause_while(hold, ack, || check().map(|_| true))
}

pub(super) fn pause_while(
    hold: &str,
    ack: &str,
    check: impl Fn() -> io::Result<bool>,
) -> io::Result<()> {
    let Some(dir) = test_dir() else {
        return Ok(());
    };
    let hold = dir.join(hold);
    if !hold.try_exists()? {
        return Ok(());
    }
    struct Ack(PathBuf);
    impl Drop for Ack {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }
    let marker = dir.join(ack);
    fs::File::create_new(&marker)?;
    let _ack = Ack(marker);
    while hold.try_exists()? {
        if !check()? {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(5));
    }
    check().map(|_| ())
}
