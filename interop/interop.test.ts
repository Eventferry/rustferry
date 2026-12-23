import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { randomBytes } from "node:crypto";
import { Relay, NoopLogger, type OutboxMessageInput } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";
import {
  PostgresStore,
  createMigrationSql,
  createNotifyTriggerSql,
  createRetentionIndexSql,
} from "@eventferry/postgres";
import type { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  brokers,
  collectMessages,
  createTopic,
  newPool,
  uniqueName,
  type ConsumedMessage,
} from "./helpers.js";

let pool: Pool;

beforeAll(() => {
  pool = newPool();
  rustBin(); // fail loudly before any container-backed test runs
});
afterAll(async () => {
  await pool.end();
});

/** The Rust side: the `interop` example binary, built by `cargo build --example interop`. */
function rustBin(): string {
  const bin = process.env.EVENTFERRY_INTEROP_BIN;
  if (!bin) {
    throw new Error(
      "EVENTFERRY_INTEROP_BIN is not set. Build the binary with " +
        "`cargo build --example interop --features postgres,kafka` and point the variable at it; " +
        "these tests never skip the Rust side.",
    );
  }
  if (!existsSync(bin)) throw new Error(`EVENTFERRY_INTEROP_BIN does not exist: ${bin}`);
  return bin;
}

/** Starts the binary at once; resolves with its stdout when it exits with 0. */
function rust(args: string[], stdin = ""): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(rustBin(), args, { env: process.env, stdio: ["pipe", "pipe", "pipe"] });
    const out: Buffer[] = [];
    const err: Buffer[] = [];
    child.stdout.on("data", (c: Buffer) => out.push(c));
    child.stderr.on("data", (c: Buffer) => err.push(c));
    child.on("error", reject);
    child.on("close", (code) =>
      code === 0
        ? resolve(Buffer.concat(out).toString("utf8"))
        : reject(new Error(`interop ${args.join(" ")} exited with ${code}: ${Buffer.concat(err)}`)),
    );
    child.stdin.end(stdin);
  });
}

/** What `interop relay` prints when its table is drained. */
async function rustRelay(table: string, dlqTopic: string): Promise<number> {
  const out = await rust(["relay", table, dlqTopic]);
  return (JSON.parse(out.trim().split("\n").at(-1)!) as { published: number }).published;
}

async function newTable(prefix: string): Promise<string> {
  const table = uniqueName(prefix);
  await pool.query(createMigrationSql(table));
  return table;
}

/** Waits until no row of `table` is pending, processing or failed. */
async function drained(table: string, timeoutMs = 120_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const res = await pool.query(`SELECT count(*)::int AS open FROM ${table} WHERE status IN (0, 1, 3)`);
    if ((res.rows[0] as { open: number }).open === 0) return;
    if (Date.now() > deadline) throw new Error(`${table} was not drained within ${timeoutMs} ms`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

/** Drains `table` with the published TypeScript relay; resolves with the number of rows it published. */
async function tsRelay(table: string, dlqTopic: string): Promise<number> {
  const { relay, published } = tsRelayFor(table, dlqTopic);
  await relay.start();
  try {
    await drained(table);
  } finally {
    await relay.stop();
  }
  return published();
}

function tsRelayFor(table: string, dlqTopic: string): { relay: Relay; published: () => number } {
  let count = 0;
  const relay = new Relay({
    store: new PostgresStore({ pool, table }),
    publisher: new KafkaPublisher({ brokers: brokers() }),
    batchSize: 10,
    pollIntervalMs: 100,
    dlq: { topic: dlqTopic },
    logger: new NoopLogger(),
    hooks: {
      onPublished: () => {
        count += 1;
      },
    },
  });
  return { relay, published: () => count };
}

function omit(headers: Record<string, string>, names: string[]): Record<string, string> {
  return Object.fromEntries(Object.entries(headers).filter(([k]) => !names.includes(k)));
}

/** A fixed, valid UUID per index, so that two tables hold the same message ids. */
function uuid(n: number): string {
  return `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
}

function byMessageId(messages: ConsumedMessage[]): Record<string, unknown> {
  return Object.fromEntries(
    messages.map((m) => [
      m.headers["message-id"],
      {
        key: m.key,
        value: m.value.toString("utf8"),
        valueHex: m.value.toString("hex"),
        headers: m.headers,
        partition: m.partition,
      },
    ]),
  );
}

describe("eventferry Rust crate and @eventferry/* npm packages", () => {
  it("emits the same migration SQL", async () => {
    const table = uniqueName("orders_outbox");
    expect(await rust(["ddl", table])).toBe(createMigrationSql(table));
    expect(await rust(["ddl", table, "migration"])).toBe(createMigrationSql(table));
    expect(await rust(["ddl", table, "notify"])).toBe(createNotifyTriggerSql(table, "orders_channel"));
    expect(await rust(["ddl", table, "retention"])).toBe(createRetentionIndexSql(table));
  });

  it("stores identical rows", async () => {
    const messages: (OutboxMessageInput & { traceId?: string })[] = [
      {
        topic: "orders.created",
        aggregateType: "order",
        aggregateId: "sipariş-ünï-😀",
        payload: { name: "Şişli – 日本語 😀", total: 12.5, lines: [{ sku: "a-1", qty: 2 }, null] },
        messageId: uuid(1),
      },
      {
        topic: "orders.updated",
        aggregateType: "order",
        aggregateId: "order-2",
        key: "customer-7",
        headers: { "x-source": "checkout", "x-ünï": "ç" },
        payload: { status: "paid", paidAt: "2026-01-02T03:04:05.678Z" },
        messageId: uuid(2),
        traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
      },
      {
        topic: "orders.cancelled",
        aggregateType: "order",
        aggregateId: "order-3",
        payload: { id: 3 },
        messageId: uuid(3),
      },
    ];
    const rustTable = await newTable("orders_rust");
    const tsTable = await newTable("orders_ts");

    await rust(["enqueue", rustTable], messages.map((m) => JSON.stringify(m)).join("\n") + "\n");

    const store = new PostgresStore({ pool, table: tsTable });
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      for (const m of messages) await store.enqueue(client, m);
      await client.query("COMMIT");
    } finally {
      client.release();
    }

    const cols = `message_id, aggregate_type, aggregate_id, topic, "key", payload::text, headers::text, trace_id, status, attempts`;
    const rows = async (table: string) =>
      (await pool.query(`SELECT ${cols} FROM ${table} ORDER BY id`)).rows;
    const rustRows = await rows(rustTable);
    expect(rustRows).toHaveLength(3);
    expect(rustRows).toEqual(await rows(tsTable));
  });

  it("publishes identical messages", async () => {
    // Raw jsonb text, so that each side parses and writes the number exactly as it was stored.
    // Left out on purpose: integers beyond +-(2^53 - 1). Rust keeps them exact, TypeScript
    // rounds them to a double; that difference is deliberate. `1e400` is left out as well
    // (JavaScript reads Infinity, Rust dead-letters the row), and so is `\u0000`, which jsonb refuses.
    const corpus = [
      '{"b":1.0,"a":2}',
      "-0",
      "1e21",
      "1e20",
      "1e-7",
      "0.000001",
      "123456789.123456789",
      "51.248178375505404",
      "31.245270191439438",
      "5e-324",
      "1.7976931348623157e308",
      "9007199254740991",
      "-9007199254740991",
      "-1",
      "-123456789012",
      '{"b":1,"10":2,"2":3,"01":4,"4294967294":5,"4294967295":6,"-1":7}',
      '{"0":{"1":{"2":"x","b":1}},"a":{"10":1,"9":2,"x":[{"7":1,"3":2}]}}',
      '{"a":1,"a":2}',
      "{}",
      '{"ключ":1,"キー":{"ü":[1]},"a":2,"ş":"😀"}',
      '"\\u001f\\u007f\\u2028/ş😀"',
      '[null,true,false,"",{},[]]',
      '{"a":[1.50,{"z":1,"b":2}]}',
    ];
    interface Row {
      aggregateId: string;
      payload: string;
      key: string | null;
      headers: Record<string, string>;
      traceId: string | null;
    }
    const rows: Row[] = [
      ...corpus.map((payload, i) => ({
        aggregateId: `corpus-${i}`,
        payload,
        key: null,
        headers: {},
        traceId: null,
      })),
      { aggregateId: "keyed", payload: '{"n":1}', key: "customer-9", headers: {}, traceId: null },
      // An empty key is a key: it must hash like the empty byte string on both sides.
      { aggregateId: "empty-key", payload: '{"n":2}', key: "", headers: {}, traceId: null },
      { aggregateId: "unicode-key", payload: '{"n":3}', key: "müşteri-ş😀", headers: {}, traceId: null },
      {
        aggregateId: "headed",
        payload: '{"n":4}',
        key: null,
        // The last two are set by the relay itself and must win over the stored ones.
        headers: { "x-source": "checkout", "x-ünï": "ç", "content-type": "text/plain", "message-id": "spoofed" },
        traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
      },
    ];

    const run = async (
      table: string,
      topic: string,
      dlq: string,
      drain: (table: string, dlq: string) => Promise<number>,
    ) => {
      await Promise.all([topic, dlq].map((t) => createTopic(t, t === topic ? 12 : 1)));
      for (const [i, r] of rows.entries()) {
        await pool.query(
          `INSERT INTO ${table} (message_id, aggregate_type, aggregate_id, topic, "key", payload, headers, trace_id)
           VALUES ($1, 'order', $2, $3, $4, $5::jsonb, $6::jsonb, $7)`,
          [uuid(i), r.aggregateId, topic, r.key, r.payload, JSON.stringify(r.headers), r.traceId],
        );
      }
      expect(await drain(table, dlq)).toBe(rows.length);
      return collectMessages(topic, rows.length, 60_000, 1_000);
    };

    const rustTable = await newTable("orders_rust");
    const tsTable = await newTable("orders_ts");
    const rustMessages = await run(rustTable, uniqueName("orders_rust"), uniqueName("dlq_rust"), rustRelay);
    const tsMessages = await run(tsTable, uniqueName("orders_ts"), uniqueName("dlq_ts"), tsRelay);

    expect(rustMessages).toHaveLength(rows.length);
    expect(tsMessages).toHaveLength(rows.length);
    // Without a spread over many partitions the partition comparison would prove nothing.
    expect(new Set(tsMessages.map((m) => m.partition)).size).toBeGreaterThan(4);
    expect(byMessageId(rustMessages)).toEqual(byMessageId(tsMessages)); // key, value bytes, headers, partition
  });

  it("lets both relays drain one table without loss, duplicates or reordering", async ({ annotate }) => {
    const aggregates = 40;
    const perAggregate = 50;
    const total = aggregates * perAggregate;
    const topic = uniqueName("orders_shared");
    const dlq = uniqueName("dlq_shared");
    await Promise.all([createTopic(topic, 12), createTopic(dlq)]);
    const table = await newTable("orders_shared");
    // Row ids grow with `seq`, so the id order inside an aggregate is its sequence order.
    await pool.query(
      `INSERT INTO ${table} (aggregate_type, aggregate_id, topic, payload)
       SELECT 'order', 'agg-' || a, $1, jsonb_build_object('agg', a, 'seq', s)
       FROM generate_series(0, $2::int - 1) AS s, generate_series(0, $3::int - 1) AS a
       ORDER BY s, a`,
      [topic, perAggregate, aggregates],
    );

    const rustRun = rustRelay(table, dlq); // starts the process now
    const ts = tsRelayFor(table, dlq);
    await ts.relay.start();
    try {
      await drained(table);
    } finally {
      await ts.relay.stop();
    }
    const rustPublished = await rustRun;
    const tsPublished = ts.published();

    // Neither relay may have done the work alone, or this test would prove nothing about sharing.
    expect(rustPublished).toBeGreaterThan(0);
    expect(tsPublished).toBeGreaterThan(0);
    expect(rustPublished + tsPublished).toBe(total);
    await annotate(`published by the Rust relay: ${rustPublished}, by the TypeScript relay: ${tsPublished}`);

    const messages = await collectMessages(topic, total, 120_000, 3_000);
    expect(messages).toHaveLength(total);
    expect(new Set(messages.map((m) => m.headers["message-id"])).size).toBe(total);
    const sequences = new Map<string, number[]>();
    for (const m of messages) {
      const { seq } = JSON.parse(m.value.toString("utf8")) as { seq: number };
      const id = m.headers["aggregate-id"]!;
      sequences.set(id, [...(sequences.get(id) ?? []), seq]);
    }
    expect(sequences.size).toBe(aggregates);
    for (const [, seq] of sequences) {
      expect(seq).toHaveLength(perAggregate);
      expect(seq).toEqual([...seq].sort((a, b) => a - b));
    }
    const states = await pool.query(`SELECT status, count(*)::int AS n FROM ${table} GROUP BY status`);
    expect(states.rows).toEqual([{ status: 2, n: total }]);
  });

  it("dead-letters with the same headers", async () => {
    // A record the topic refuses (max.message.bytes) is poison for both relays.
    const payload = { blob: randomBytes(5_000).toString("base64") };
    const run = async (drain: (table: string, dlq: string) => Promise<number>) => {
      const topic = uniqueName("orders_big");
      const dlq = uniqueName("dlq_big");
      await Promise.all([
        createTopic(topic, 3, [{ name: "max.message.bytes", value: "1000" }]),
        createTopic(dlq),
      ]);
      const table = await newTable("orders_big");
      await pool.query(
        `INSERT INTO ${table} (message_id, aggregate_type, aggregate_id, topic, payload, headers)
         VALUES ($1, 'order', 'order-1', $2, $3::jsonb, '{"x-source":"checkout"}'::jsonb)`,
        [uuid(1), topic, JSON.stringify(payload)],
      );
      await drain(table, dlq);
      const [copy] = await collectMessages(dlq, 1, 60_000, 1_000);
      const row = (await pool.query(`SELECT status, attempts FROM ${table}`)).rows;
      return { topic, copy: copy!, row };
    };
    const rustRun = await run(rustRelay);
    const tsRun = await run(tsRelay);

    // Headers whose values differ by nature (time, error text) or whose source differs per run.
    const own = [
      "dlq-failed-at",
      "dlq-reason",
      "dlq-error-class",
      "message-id",
      "dlq-original-message-id",
      "original-topic",
      "dlq-original-topic",
    ];
    for (const { topic, copy, row } of [rustRun, tsRun]) {
      expect(row).toEqual([{ status: 4, attempts: 1 }]);
      expect(copy.headers["original-topic"]).toBe(topic);
      expect(copy.headers["dlq-original-topic"]).toBe(topic);
      expect(copy.headers["message-id"]).toBe(uuid(1));
      expect(copy.headers["dlq-original-message-id"]).toBe(uuid(1));
      expect(copy.headers["dlq-reason"]).not.toBe("");
      expect(copy.headers["dlq-error-class"]).not.toBe("");
      expect(Number.isNaN(Date.parse(copy.headers["dlq-failed-at"]!))).toBe(false);
    }
    expect(Object.keys(rustRun.copy.headers).sort()).toEqual(Object.keys(tsRun.copy.headers).sort());
    expect(omit(rustRun.copy.headers, own)).toEqual(omit(tsRun.copy.headers, own));
    expect(rustRun.copy.key).toBe(tsRun.copy.key);
    expect(rustRun.copy.value.toString("utf8")).toBe(tsRun.copy.value.toString("utf8"));
  });
});
