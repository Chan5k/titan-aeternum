import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import net from "node:net";
import { test } from "node:test";
import { TitanClient, TitanError, type Json } from "../typescript/index.js";

const sql = "SELECT $1 AS answer, $2 AS label, $3 AS missing";
const params = [42, "TITAN's ✓\nread", null];
const nodes = [1, 2, 3, 4, 5] as const;
type NodeId = typeof nodes[number];
type Payload = Record<string, Json>;

// No I/O in offline tests. The production sql() and transaction() drive this transport.
class ScriptedClient extends TitanClient {
  readonly calls: { node: NodeId; payload: Payload }[] = [];
  constructor(private replies: (Json | Error)[]) { super("unused"); }
  override async request(node: NodeId, payload: Payload): Promise<Json> {
    this.calls.push({ node, payload: structuredClone(payload) });
    const next = this.replies.shift();
    if (next === undefined) throw new TitanError("TEST", "unexpected call");
    if (next instanceof Error) throw next;
    return next;
  }
}

test("redirect and transport retry reuse command ID; next query remembers leader", async () => {
  const ok = { rows: [params] };
  const client = new ScriptedClient([
    new TitanError("NOT_LEADER", "go to leader", 3), new Error("transport timeout"), ok, ok,
  ]);
  assert.deepEqual((await client.sql(sql, params)).rows, [params]);
  await client.sql(sql, params);
  const calls = client.calls;
  assert.equal(calls.length, 4);
  assert.equal(calls[0].node, 1);
  assert.equal(calls[3].node, calls[2].node);
  const first = calls[0].payload;
  assert.deepEqual(calls[1].payload, first);
  assert.deepEqual(calls[2].payload, first);
  assert.deepEqual(first.params, params);
  assert.ok(first.request_id);
  assert.notEqual(calls[3].payload.request_id, first.request_id);
});

test("invalid inputs reject before transport and are not retried", async t => {
  const socket = t.mock.method(net, "createConnection", () => {
    throw new TypeError("must not open a socket");
  });
  const client = new TitanClient("unused");
  const cycle: Json[] = [];
  cycle.push(cycle);
  await assert.rejects(client.request(1, { cycle }), /acyclic JSON/);
  await assert.rejects(client.request(1, { nested: { n: NaN } }), /finite numbers/);
  for (const invalid of [NaN, Infinity, -Infinity, cycle, {}]) {
    await assert.rejects(client.sql(sql, [invalid]), /finite scalar/);
  }
  await assert.rejects(client.sql("  "), /nonempty SQL/);
  await assert.rejects(client.sql(sql, params, { tx: "" }), /transaction ID/);
  await assert.rejects(client.sql(sql, params, { requestId: "x\n" }), /request or transaction ID/);
  assert.throws(() => new TitanClient("unused", NaN), /timeout/);
  assert.equal(socket.mock.callCount(), 0);
});

test("in-flight retries are independent of caller mutations", async () => {
  const values = [...params];
  const client = new ScriptedClient([new Error("lost reply"), {}]);
  const pending = client.sql(sql, values, { requestId: "stable" });
  values[0] = 100;
  await pending;
  assert.equal(client.calls.length, 2);
  assert.deepEqual(client.calls[0].payload, client.calls[1].payload);
  assert.deepEqual(client.calls[1].payload.params, params);
  assert.equal(client.calls[1].payload.request_id, "stable");
});

test("nonretryable SQL error is delivered once", async () => {
  const client = new ScriptedClient([new TitanError("SQL_ERROR", "bad binding")]);
  await assert.rejects(client.sql(sql), { code: "SQL_ERROR" });
  assert.equal(client.calls.length, 1);
});

test("transaction uses the same tx with new IDs; rolls back callback errors", async () => {
  for (const fail of [false, true]) {
    const client = new ScriptedClient([{}, { rows: [params] }, {}]);
    const work = client.transaction(async query => {
      const result = await query(sql, params);
      if (fail) throw new Error("application error");
      return result.rows;
    });
    if (fail) await assert.rejects(work, /application error/);
    else assert.deepEqual(await work, [params]);
    const sent = client.calls.map(c => c.payload);
    assert.deepEqual(sent.map(q => q.sql), ["BEGIN", sql, fail ? "ROLLBACK" : "COMMIT"]);
    assert.ok(sent[0].tx);
    assert.equal(new Set(sent.map(q => q.tx)).size, 1);
    assert.equal(new Set(sent.map(q => q.request_id)).size, 3);
  }
});

test("live cluster: leader hint and round trip of bound values",
  { skip: !process.argv.includes("--live") }, async () => {
    const token = process.env.TITAN_TOKEN;
    if (!token) throw new Error("Missing TITAN_TOKEN; use --env-file-if-exists=.env");
    const client = new TitanClient(token);
    const states = await Promise.all(nodes.map(async node => {
      const status = await client.status(node);
      assert.ok(status && typeof status === "object" && !Array.isArray(status));
      assert.equal(status.id, node);
      return { node, role: status.role, leader: status.leader_id };
    }));
    const leaders = states.filter(s => s.role === "leader");
    assert.equal(leaders.length, 1);
    const leader = leaders[0].node;
    assert.ok(states.every(s => s.leader === leader));
    const follower = states.find(s => s.role === "follower")?.node;
    assert.ok(follower);
    const requestId = randomUUID();
    await assert.rejects(
      client.request(follower, { type: "sql", sql, params, request_id: requestId }),
      (error: unknown) => error instanceof TitanError &&
        error.code === "NOT_LEADER" && error.leaderId === leader,
    );
    const result = await client.sql(sql, params, { requestId });
    assert.deepEqual(result.columns, ["answer", "label", "missing"]);
    assert.deepEqual(result.rows, [params]);
    console.log("TypeScript: follower %d -> leader %d; bound values verified", follower, leader);
  },
);
