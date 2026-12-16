//! Full real sequential-commit budget; can be slow on synchronous disks.
use std::io::{self, ErrorKind};
use tempfile::tempdir;
use titan::phase5_temporal::{TemporalStore, MAX_REVISIONS};

#[test]
fn global_capacity_preserves_every_revision_across_full_reopen() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    for revision in 1..=MAX_REVISIONS {
        let key = revision.to_be_bytes();
        assert_eq!(db.correct(&key, 0, 1, &key)?, revision);
    }
    assert_eq!(
        db.correct(b"extra", 0, 1, b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    db.checkpoint()?;
    drop(db);
    let db = TemporalStore::open(dir.path())?;
    assert_eq!(db.watermark()?, MAX_REVISIONS);
    assert_eq!(
        db.correct(b"extra", 0, 1, b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(db.query(b"extra", 0, None)?, None);
    let view = db.reconstruct(0, None)?;
    assert_eq!(view.rows.len() as u64, MAX_REVISIONS);
    for (n, (key, row)) in view.rows.into_iter().enumerate() {
        let rev = n as u64 + 1;
        assert_eq!(key, rev.to_be_bytes());
        assert_eq!(row.revision, rev);
        assert_eq!(row.value, key);
        assert_eq!(db.query(&key, 0, Some(rev - 1))?, None);
        assert_eq!(db.query(&key, 0, Some(rev))?, Some(row));
    }
    println!(
        "commits={MAX_REVISIONS} reconstructed_rows={MAX_REVISIONS} checked_as_of={}",
        MAX_REVISIONS * 2
    );
    Ok(())
}
