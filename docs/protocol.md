# TITAN localhost wire protocol

Transport: one newline-delimited UTF-8 JSON request and response per TCP connection. The server closes the connection after a reply. Start with the Python SDK for retries and request correlation. Request and response size are bounded at the node; oversized frames are rejected. The default local bind is loopback-only. Do not tunnel these unencrypted sockets to another machine.

## SQL

```json
{"type":"sql","token":"<client token>","sql":"SELECT id FROM customer WHERE id = $1","params":[17],"request_id":"client-generated-unique-id"}
```

Successful response: `{"ok":true,"result":{...},"index":23,"term":4}`. Code and message fields on error: `{"ok":false,"code":"NOT_LEADER","error":"...","leader_id":2}`. SQL may return columns, rows, row counts, or execution plan nodes. Query success always comes from a committed, durably applied entry. An error after a transport time-out does not prove a write failed; reuse the exact same request id and payload while still within the bounded dedup interval.

Send `BEGIN`, SQL statements, then `COMMIT` or `ROLLBACK` with the same client-generated `tx` identifier for explicit transactions. Commit conflicts are logical rejection, not success. Do not blindly retry individual operations inside an aborted transaction; start a new transaction and recompute from a fresh snapshot.

## Admin and peer traffic

Operator requests: `{"type":"status","token":"<operator token>"}`, `{"type":"checkpoint","token":"..."}`, and `{"type":"partition","token":"...","peer":3,"blocked":true}`. The last controls only outbound/inbound application RPC filters for that peer ID. It does not modify the host network. Replay queries use `type:"replay"` and a numeric `seed`.

Peer traffic uses a distinct peer-only token and `{"type":"raft","from":2,"rpc":{...},"token":"<peer token>"}`. Raft RPCs are version-coupled to this binary. Do not send peer credentials to client code or the browser.

On Windows, the launcher keeps both tokens in the private project `.env` file. The console sends its token only from the server to the nodes. TLS and user-level roles are not implied by the token check.
