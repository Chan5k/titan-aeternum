//! Dedicated local-client protocol. It has no Raft/peer, PgWire, snapshot,
//! switch-mode, metadata, or transaction/session request variants.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io;

pub(crate) const MAX_FRAME: usize = 8 * 1024;
pub(crate) const MAX_REPLY: usize = 512 * 1024;
pub(crate) const MAX_ENTRIES: usize = 64;
const CLIENT_MAGIC: &str = "titan/typed-one-voter/client/v1";
const LOG_MAGIC: &str = "titan/typed-one-voter/log/v1";

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Status { protocol: String, scope: String },
    Read { protocol: String, scope: String, sql: String, #[serde(default)] params: Vec<Value> },
    Write { protocol: String, scope: String, sql: String, #[serde(default)] params: Vec<Value> },
}

pub(super) enum Command {
    Status,
    Read(Value),
    Write(Value),
}

fn exact_scope(protocol: &str, scope: &str, adopted: &str) -> io::Result<()> {
    if protocol != CLIENT_MAGIC || scope != adopted {
        return Err(invalid("wrong typed lab protocol or volume scope"));
    }
    Ok(())
}

pub(super) fn decode(frame: &[u8], adopted: &str) -> io::Result<Command> {
    if frame.is_empty() || frame.len() > MAX_FRAME {
        return Err(invalid("typed lab frame bounds exceeded"));
    }
    match serde_json::from_slice::<Request>(frame)? {
        Request::Status { protocol, scope } => {
            exact_scope(&protocol, &scope, adopted)?;
            Ok(Command::Status)
        }
        Request::Read { protocol, scope, sql, params } => {
            exact_scope(&protocol, &scope, adopted)?;
            crate::sql::typed_serving_statement(&sql, &params, false).map_err(invalid)?;
            Ok(Command::Read(json!({"type":"sql", "sql":sql, "params":params})))
        }
        Request::Write { protocol, scope, sql, params } => {
            exact_scope(&protocol, &scope, adopted)?;
            crate::sql::typed_serving_statement(&sql, &params, true).map_err(invalid)?;
            Ok(Command::Write(json!({"type":"sql", "sql":sql, "params":params})))
        }
    }
}

pub(crate) fn validate_engine_command(command: &Value) -> io::Result<()> {
    let m = command.as_object().ok_or_else(|| invalid("typed lab Engine command must be an object"))?;
    if m.len()!=3 || m.get("type").and_then(Value::as_str)!=Some("sql") {
        return Err(invalid("unexpected typed lab Engine command fields"));
    }
    let sql = m.get("sql").and_then(Value::as_str).ok_or_else(|| invalid("typed lab statement requires SQL"))?;
    let params = m.get("params").and_then(Value::as_array).ok_or_else(|| invalid("typed lab statement requires params"))?;
    crate::sql::typed_serving_statement(sql, params, true).map_err(invalid)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LogEntry {
    format: String,
    scope: String,
    command: Value,
}

pub(super) fn seal_entry(command: Value, scope: &str) -> io::Result<Value> {
    validate_engine_command(&command)?;
    Ok(serde_json::to_value(LogEntry { format: LOG_MAGIC.into(), scope: scope.into(), command })?)
}

pub(crate) fn open_entry(entry: &Value, scope: &str) -> io::Result<Value> {
    let envelope = serde_json::from_value::<LogEntry>(entry.clone())?;
    if envelope.format != LOG_MAGIC || envelope.scope != scope {
        return Err(invalid("typed lab Journal entry format or volume scope mismatch"));
    }
    validate_engine_command(&envelope.command)?;
    Ok(envelope.command)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_scoped_client_shapes_and_current_typed_sql_are_admitted() {
        let accepted=json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"a","sql":
            "CREATE TABLE wallet (id UUID PRIMARY KEY, bal NUMERIC(38,12))"});
        let decode_json=|v:&Value| decode(&serde_json::to_vec(v).unwrap(),"a");
        assert!(matches!(decode_json(&accepted).unwrap(),Command::Write(_)));
        for v in [
            json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"b","sql":"DELETE FROM wallet"}),
            json!({"op":"write","protocol":"ordinary","scope":"a","sql":"DELETE FROM wallet"}),
            json!({"op":"snapshot","protocol":CLIENT_MAGIC,"scope":"a"}),
            json!({"op":"raft","protocol":CLIENT_MAGIC,"scope":"a"}),
            json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"a","sql":"CREATE TABLE legacy (id UUID, n NUMERIC)"}),
            json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"a","sql":"CREATE TABLE bad (id UUID REFERENCES parent(id))"}),
            json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"a","sql":"BEGIN"}),
            json!({"op":"write","protocol":CLIENT_MAGIC,"scope":"a","sql":"INSERT INTO wallet VALUES ($1)","params":[{"$uuid":"x"}]}),
            json!({"op":"read","protocol":CLIENT_MAGIC,"scope":"a","sql":"DELETE FROM wallet"}),
            json!({"op":"read","protocol":CLIENT_MAGIC,"scope":"a","sql":"EXPLAIN SELECT id FROM wallet"}),
        ] {assert!(decode_json(&v).is_err(),"{v}");}
        assert!(decode(br#"{"op":"status","op":"status","protocol":"titan/typed-one-voter/client/v1","scope":"a"}"#,"a").is_err());
    }
    #[test]
    fn journal_envelope_cannot_cross_scope_or_carry_hidden_command_fields() {
        let native=json!({"type":"sql","sql":"DELETE FROM wallet WHERE id=$1","params":["00000000-0000-0000-0000-000000000000"]});
        let sealed=seal_entry(native.clone(),"first").unwrap();
        assert_eq!(open_entry(&sealed,"first").unwrap(),native);
        assert!(open_entry(&sealed,"second").is_err());
        assert!(open_entry(&native,"first").is_err());
        let forbidden=json!({"type":"sql","sql":"DELETE FROM wallet","params":[],"request_id":"other"});
        assert!(seal_entry(forbidden,"first").is_err());
    }
}
