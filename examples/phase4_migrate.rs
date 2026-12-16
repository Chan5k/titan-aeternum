//! Offline logical migration of one integer-primary-key TITAN SQL table.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use titan::{phase4_storage::RecordStore, tx::Engine};

type Fallible<T> = Result<T, Box<dyn Error>>;
const BATCH: usize = 128;

fn ident(s: &str) -> Fallible<&str> {
    if s.is_empty()
        || s.len() > 63
        || !s.bytes().next().unwrap().is_ascii_lowercase()
        || !s
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err("table and column must be lowercase ASCII identifiers".into());
    }
    Ok(s)
}
fn key_for(n: i64) -> [u8; 8] {
    ((n as u64) ^ (1u64 << 63)).to_be_bytes()
}
fn visit(
    engine: &Engine,
    table: &str,
    pk: &str,
    position: usize,
    mut handle: impl FnMut(&[(i64, Vec<u8>)]) -> Fallible<()>,
) -> Fallible<(u64, String)> {
    let mut count = 0u64;
    let mut previous = None;
    let mut hash = Sha256::new();
    loop {
        let where_clause = if previous.is_some() {
            format!(" WHERE \"{pk}\" > ?")
        } else {
            String::new()
        };
        let sql =
            format!("SELECT * FROM \"{table}\"{where_clause} ORDER BY \"{pk}\" LIMIT {BATCH}");
        let params = previous.map(|k| vec![json!(k)]).unwrap_or_default();
        let result = engine.read_committed(&json!({"sql":sql,"params":params}))?;
        let rows = result["rows"]
            .as_array()
            .ok_or("SQL result did not contain rows")?;
        if rows.len() > BATCH {
            return Err("SQL result exceeded requested page".into());
        }
        let mut block = Vec::new();
        for row in rows {
            let key = row
                .get(position)
                .and_then(Value::as_i64)
                .ok_or("noninteger source key")?;
            if previous.is_some_and(|last| last >= key) {
                return Err("source keys are not strictly ordered".into());
            }
            let raw = serde_json::to_vec(row)?;
            if raw.len() > 128 * 1024 {
                return Err("source row exceeds 128 KiB migration bound".into());
            }
            hash.update(key_for(key));
            hash.update((raw.len() as u64).to_be_bytes());
            hash.update(&raw);
            previous = Some(key);
            block.push((key, raw));
            count += 1;
        }
        if block.is_empty() {
            break;
        }
        handle(&block)?;
        if rows.len() < BATCH {
            break;
        }
    }
    Ok((count, format!("{:x}", hash.finalize())))
}
fn migrate(source: &Path, destination: &Path, table: &str, pk: &str) -> Fallible<Value> {
    let table = ident(table)?;
    let pk = ident(pk)?;
    let source = source.canonicalize()?;
    if !source.join("titan.meta").is_file() {
        return Err("expected existing offline SQL store, not an empty directory".into());
    }
    let basename = destination.file_name().ok_or("target basename missing")?;
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let destination = parent.join(basename);
    if destination.starts_with(&source) {
        return Err("target must not reside inside the source".into());
    }
    // Engine::open acquires the native exclusive fence for the entire migration.
    let engine = Engine::open(&source)?;
    let catalog = engine.stats();
    let meta = catalog["catalog"]
        .as_array()
        .ok_or("missing source catalog")?
        .iter()
        .find(|r| r["name"] == table)
        .ok_or("source table missing")?;
    let columns = meta["columns"].as_array().ok_or("missing source schema")?;
    let position = columns
        .iter()
        .position(|c| c["name"] == pk && c["kind"] == "Integer" && c["primary"] == true)
        .ok_or("source requires a single INTEGER PRIMARY KEY")?;
    // Exclusive create makes repeated runs and existing targets fail closed.
    fs::create_dir(&destination)?;
    let target = RecordStore::open(&destination)?;
    let before = visit(&engine, table, pk, position, |rows| {
        let mut tx = target.begin()?;
        for (key, row) in rows {
            tx.put(&key_for(*key), row)?;
        }
        tx.commit()?;
        Ok(())
    })?;
    if Some(before.0) != meta["rows"].as_u64() {
        return Err("import count differs from source catalog".into());
    }
    target.checkpoint()?;
    drop(target);
    let target = RecordStore::open(&destination)?;
    let after = visit(&engine, table, pk, position, |rows| {
        let mut tx = target.begin()?;
        for (key, row) in rows {
            if tx.get(&key_for(*key))?.as_deref() != Some(row.as_slice()) {
                return Err(format!("post-reopen verification differs on key {key}").into());
            }
        }
        tx.commit()?;
        Ok(())
    })?;
    if before != after {
        return Err("source witness changed while fenced".into());
    }
    drop(target);
    let report = json!({"format":"titan-records-1", "source_table":table, "primary_key":pk,
        "source_applied_index":engine.applied_index(),"source_image_sha256":catalog["data_sha256"],
        "rows_verified":after.0,"ordered_key_row_sha256":after.1,"columns":columns});
    let stage = destination.join(".migration-witness.tmp");
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&stage)?;
    writeln!(f, "{}", serde_json::to_string_pretty(&report)?)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&stage, destination.join("MIGRATION-VERIFIED.json"))?;
    #[cfg(unix)]
    {
        File::open(&destination)?.sync_all()?;
        File::open(parent)?.sync_all()?;
    }
    Ok(report)
}
fn main() -> Fallible<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 4 {
        return Err("Usage: phase4_migrate OFFLINE_SQL_ENGINE NEW_RECORD_DIR TABLE PK".into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&migrate(
            Path::new(&args[0]),
            Path::new(&args[1]),
            &args[2],
            &args[3]
        )?)?
    );
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    fn apply(engine: &mut Engine, sql: &str, params: Vec<Value>) {
        let index = engine.applied_index() + 1;
        engine
            .apply(index, &json!({"type":"sql","sql":sql,"params":params}))
            .unwrap()
            .unwrap();
    }
    #[test]
    fn migrates_signed_keys_null_fields_and_paged_data_without_overwrite() {
        let base = tempdir().unwrap();
        let source = base.path().join("old");
        let target = base.path().join("new");
        let mut e = Engine::open(&source).unwrap();
        apply(
            &mut e,
            "CREATE TABLE item (title TEXT, id INTEGER PRIMARY KEY, stocked BOOLEAN)",
            vec![],
        );
        let mut ids = vec![i64::MIN, i64::MAX];
        ids.extend(-260..260);
        let params = ids
            .iter()
            .flat_map(|id| {
                [
                    if id % 5 == 0 {
                        Value::Null
                    } else {
                        json!("gear")
                    },
                    json!(id),
                    json!(id % 2 == 0),
                ]
            })
            .collect();
        let sql = format!(
            "INSERT INTO item VALUES {}",
            vec!["(?, ?, ?)"; ids.len()].join(", ")
        );
        apply(&mut e, &sql, params);
        assert!(
            migrate(&source, &target, "item", "id").is_err(),
            "live source fence"
        );
        assert!(!target.exists());
        drop(e);
        let m = migrate(&source, &target, "item", "id").unwrap();
        assert_eq!(m["rows_verified"], json!(522));
        let report: Value =
            serde_json::from_slice(&fs::read(target.join("MIGRATION-VERIFIED.json")).unwrap())
                .unwrap();
        assert_eq!(report, m);
        assert!(migrate(&source, &target, "item", "id").is_err());
        let target = RecordStore::open(&target).unwrap();
        let mut t = target.begin().unwrap();
        let row: Value =
            serde_json::from_slice(&t.get(&key_for(i64::MAX)).unwrap().unwrap()).unwrap();
        assert_eq!(row, json!(["gear", i64::MAX, false]));
    }
    #[test]
    fn rejects_missing_or_nonkey_schema_before_allocating_destination() {
        let base = tempdir().unwrap();
        let source = base.path().join("old");
        let mut e = Engine::open(&source).unwrap();
        apply(&mut e, "CREATE TABLE item (id INTEGER, name TEXT)", vec![]);
        drop(e);
        let target = base.path().join("new");
        assert!(migrate(&source, &target, "item", "id").is_err());
        assert!(migrate(&source, &target, "item;drop", "id").is_err());
        assert!(!target.exists());
    }
}
