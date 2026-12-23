import { randomBytes } from "node:crypto";
import type { OutboxMessageInput } from "@eventferry/core";
import {
  PostgresStore,
  createMigrationSql,
  createNotifyTriggerSql,
  createRetentionIndexSql,
} from "@eventferry/postgres";
import type { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { collectMessages, createTopic, newPool, uniqueName, type ConsumedMessage } from "./helpers.js";
import { drained, rust, rustBin, startRustRelay, tsRelay, until, type RunningRelay } from "./relays.js";

// Not provoked here, because nothing outside the process can cause them: quota errors,
// backpressure (a full producer queue) and unknown status codes. The Rust unit tests cover them.

let pool: Pool;

beforeAll(() => {
  pool = newPool();
  rustBin(); // fail loudly before any container-backed test runs
});
afterAll(async () => {
  await pool.end();
});

async function newTable(prefix: string): Promise<string> {
  const table = uniqueName(prefix);
  await pool.query(createMigrationSql(table));
  return table;
}

type EnqueueInput = OutboxMessageInput & { traceId?: string };

/** The TypeScript store's own `enqueue`, in one transaction. */
async function tsEnqueue(table: string, messages: EnqueueInput[]): Promise<void> {
  const store = new PostgresStore({ pool, table });
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    for (const m of messages) await store.enqueue(client, m);
    await client.query("COMMIT");
  } finally {
    client.release();
  }
}

/** Runs `relay` until its table is drained and returns the record ids it published. */
async function drainWith(relay: RunningRelay, table: string): Promise<number[]> {
  try {
    await drained(pool, table, [relay]);
    return await relay.stop();
  } finally {
    await relay.stop().catch(() => undefined);
  }
}

const drainRust = (table: string, dlq: string) => drainWith(startRustRelay(table, dlq), table);
const drainTs = async (table: string, dlq: string) => {
  const relay = tsRelay(pool, table, dlq);
  await relay.start();
  return drainWith(relay, table);
};

function omit(headers: Record<string, string>, names: string[]): Record<string, string> {
  return Object.fromEntries(Object.entries(headers).filter(([k]) => !names.includes(k)));
}

/** A fixed, valid UUID per index, so that two tables hold the same message ids. */
function uuid(n: number): string {
  return `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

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
        // An empty key is a key, and must stay one in the table.
        topic: "orders.keyed",
        aggregateType: "order",
        aggregateId: "order-4",
        key: "",
        payload: { id: 4 },
        messageId: uuid(4),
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

    await tsEnqueue(tsTable, messages);

    const cols = `message_id, aggregate_type, aggregate_id, topic, "key", payload::text, headers::text, trace_id, status, attempts`;
    const rows = async (table: string) =>
      (await pool.query(`SELECT ${cols} FROM ${table} ORDER BY id`)).rows;
    const rustRows = await rows(rustTable);
    expect(rustRows).toHaveLength(messages.length);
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
      "null",
      "true",
      '{"a":[1.50,{"z":1,"b":2}]}',
    ];
    interface Row {
      aggregateId: string;
      payload: string;
      key: string | null;
      headers: Record<string, string>;
      traceId: string | null;
      /** A row a dead relay left behind: `processing`, claimed 61 s ago (the timeout is 60 s). */
      abandoned?: boolean;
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
      { aggregateId: "abandoned", payload: '{"n":5}', key: null, headers: {}, traceId: null, abandoned: true },
    ];

    const run = async (
      table: string,
      topic: string,
      dlq: string,
      drain: (table: string, dlq: string) => Promise<number[]>,
    ) => {
      await Promise.all([topic, dlq].map((t) => createTopic(t, t === topic ? 12 : 1)));
      for (const [i, r] of rows.entries()) {
        await pool.query(
          `INSERT INTO ${table} (message_id, aggregate_type, aggregate_id, topic, "key", payload, headers, trace_id, status, claimed_at)
           VALUES ($1, 'order', $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8::smallint,
                   CASE WHEN $8::smallint = 1 THEN now() - interval '61 seconds' END)`,
          [uuid(i), r.aggregateId, topic, r.key, r.payload, JSON.stringify(r.headers), r.traceId, r.abandoned ? 1 : 0],
        );
      }
      expect(await drain(table, dlq)).toHaveLength(rows.length);
      return collectMessages(topic, rows.length, 60_000, 1_000);
    };

    const rustTable = await newTable("orders_rust");
    const tsTable = await newTable("orders_ts");
    const rustMessages = await run(rustTable, uniqueName("orders_rust"), uniqueName("dlq_rust"), drainRust);
    const tsMessages = await run(tsTable, uniqueName("orders_ts"), uniqueName("dlq_ts"), drainTs);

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

    // The TypeScript relay joins only when the Rust relay has finished a row, so that both
    // work on a nearly full table and the claim, SKIP LOCKED and the hand-over really race.
    const rustRelay = startRustRelay(table, dlq);
    const ts = tsRelay(pool, table, dlq);
    try {
      await until("the Rust relay to finish a row", [rustRelay], 60_000, async () => {
        return ((await pool.query(`SELECT 1 FROM ${table} WHERE status = 2 LIMIT 1`)).rowCount ?? 0) > 0;
      });
      await ts.start();
      await drained(pool, table, [rustRelay, ts]);
    } finally {
      await Promise.all([rustRelay.stop(), ts.stop()].map((p) => p.catch(() => undefined)));
    }
    const rustIds = new Set(await rustRelay.stop());
    const tsIds = new Set(await ts.stop());

    expect(rustIds.size).toBeGreaterThan(0);
    expect(tsIds.size).toBeGreaterThan(0);
    expect([...rustIds].filter((id) => tsIds.has(id))).toEqual([]); // no row published twice
    const all = (await pool.query(`SELECT id::int AS id, aggregate_id FROM ${table}`)).rows as {
      id: number;
      aggregate_id: string;
    }[];
    expect(rustIds.size + tsIds.size).toBe(total);
    expect(all.every((r) => rustIds.has(r.id) || tsIds.has(r.id))).toBe(true);
    // The order across relays only gets tested if an aggregate passes from one relay to the other.
    const sharedAggregates = new Set(
      all.filter((r) => rustIds.has(r.id)).map((r) => r.aggregate_id),
    );
    const shared = new Set(all.filter((r) => tsIds.has(r.id) && sharedAggregates.has(r.aggregate_id)).map((r) => r.aggregate_id));
    expect(shared.size).toBeGreaterThanOrEqual(aggregates / 2);
    // Sharing aggregates is not enough: a relay that stops before the other starts shares them too.
    // Walking the rows in id order, the publishing relay must change often (batches alternate).
    const owners = [...all].sort((a, b) => a.id - b.id).map((r) => rustIds.has(r.id));
    const switches = owners.filter((owner, i) => i > 0 && owner !== owners[i - 1]).length;
    expect(switches).toBeGreaterThanOrEqual(10);
    await annotate(
      `published by the Rust relay: ${rustIds.size}, by the TypeScript relay: ${tsIds.size}; aggregates with rows from both: ${shared.size} of ${aggregates}; relay changes in id order: ${switches}`,
    );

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
    const run = async (drain: (table: string, dlq: string) => Promise<number[]>) => {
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
    const rustRun = await run(drainRust);
    const tsRun = await run(drainTs);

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

  describe.each([
    { first: "rust", second: "ts" },
    { first: "ts", second: "rust" },
  ] as const)("a row that failed under the $first relay is finished by the $second relay", ({ first, second }) => {
    it("keeps its retry state and its place in the aggregate", async () => {
      const table = await newTable("orders_retry");
      // The topic does not exist yet, and the broker does not create it (see containers.ts):
      // both libraries report a retriable failure.
      const topic = uniqueName("orders_retry");
      const dlq = uniqueName("dlq_retry");
      await createTopic(dlq);
      const messages: EnqueueInput[] = [1, 2].map((n) => ({
        topic,
        aggregateType: "order",
        aggregateId: "order-1",
        payload: { n },
      }));
      // The first library writes the rows with its own `enqueue`; no message id is given.
      if (first === "rust") await rust(["enqueue", table], messages.map((m) => JSON.stringify(m)).join("\n") + "\n");
      else await tsEnqueue(table, messages);

      const rows = async () =>
        (
          await pool.query(
            `SELECT message_id::text, status::int, attempts,
                    next_retry_at IS NOT NULL AS has_retry,
                    coalesce(next_retry_at <= now() + interval '30 seconds', false) AS retry_soon,
                    claimed_at IS NULL AS unclaimed, processed_at IS NULL AS unprocessed
             FROM ${table} ORDER BY id`,
          )
        ).rows as {
          message_id: string;
          status: number;
          attempts: number;
          has_retry: boolean;
          retry_soon: boolean;
          unclaimed: boolean;
          unprocessed: boolean;
        }[];

      const relay = first === "rust" ? startRustRelay(table, dlq) : tsRelay(pool, table, dlq);
      try {
        await relay.start?.();
        // `failed` lasts only a moment before the relay claims the row again, so wait for the
        // attempt and let the relay end its batch: a graceful stop leaves the row `failed`.
        await until("the first row to fail", [relay], 120_000, async () => (await rows())[0]!.attempts >= 1);
        await relay.stop();
      } finally {
        await relay.stop().catch(() => undefined);
      }

      const [head, tail] = await rows();
      expect(head).toMatchObject({ status: 3, has_retry: true, retry_soon: true, unprocessed: true });
      expect(head!.attempts).toBeGreaterThanOrEqual(1);
      // The head row holds its successor back: it was never claimed.
      expect(tail).toMatchObject({ status: 0, attempts: 0, has_retry: false, unclaimed: true });
      const shape = [head, tail].map((r) => ({
        status: r!.status,
        retried: r!.attempts > 0,
        has_retry: r!.has_retry,
        unclaimed: r!.unclaimed,
        unprocessed: r!.unprocessed,
      }));
      const attemptsBefore = head!.attempts;

      await createTopic(topic);
      await (second === "rust" ? drainRust : drainTs)(table, dlq);
      const [done1, done2] = await rows();
      expect([done1!.status, done2!.status]).toEqual([2, 2]);
      expect([done1!.attempts, done2!.attempts]).toEqual([attemptsBefore, 0]); // a success counts no attempt
      const published = await collectMessages(topic, 2, 60_000, 2_000);
      expect(published.map((m) => JSON.parse(m.value.toString("utf8")))).toEqual([{ n: 1 }, { n: 2 }]);
      expect(published.map((m) => m.headers["message-id"])).toEqual([done1!.message_id, done2!.message_id]);
      expect(published.every((m) => UUID.test(m.headers["message-id"]!))).toBe(true);

      // The state a failed row is left in must look the same whichever library failed it.
      expect(shape).toEqual([
        { status: 3, retried: true, has_retry: true, unclaimed: false, unprocessed: true },
        { status: 0, retried: false, has_retry: false, unclaimed: true, unprocessed: true },
      ]);
    });
  });

  it("keeps a row whose dead letter cannot be sent", async () => {
    // The record is too large for its topic, and the dead-letter topic refuses it as well.
    const payload = { blob: randomBytes(5_000).toString("base64") };
    const refuse = [{ name: "max.message.bytes", value: "1000" }];
    const run = async (kind: "rust" | "ts") => {
      const topic = uniqueName("orders_nodlq");
      const dlq = uniqueName("dlq_nodlq");
      await Promise.all([createTopic(topic, 1, refuse), createTopic(dlq, 1, refuse)]);
      const table = await newTable("orders_nodlq");
      await pool.query(
        `INSERT INTO ${table} (aggregate_type, aggregate_id, topic, payload) VALUES ('order', 'order-1', $1, $2::jsonb)`,
        [topic, JSON.stringify(payload)],
      );
      const relay = kind === "rust" ? startRustRelay(table, dlq) : tsRelay(pool, table, dlq);
      const state = async () =>
        (
          await pool.query(
            `SELECT status::int, attempts, extract(epoch FROM next_retry_at - now())::float8 AS retry_in FROM ${table}`,
          )
        ).rows[0] as { status: number; attempts: number; retry_in: number | null };
      try {
        await relay.start?.();
        await until("the row to be kept for a retry", [relay], 120_000, async () => (await state()).status === 3);
        await relay.stop();
      } finally {
        await relay.stop().catch(() => undefined);
      }
      return state();
    };
    const rustState = await run("rust");
    const tsState = await run("ts");
    for (const state of [rustState, tsState]) {
      expect(state.status).toBe(3); // not dead: the copy was never accepted
      expect(state.attempts).toBe(1);
      expect(state.retry_in!).toBeGreaterThan(20); // the 30 s cap, minus the time the test took
      // The relay writes the time of this machine, now() is the container's clock.
      expect(state.retry_in!).toBeLessThan(31);
    }
    expect({ ...rustState, retry_in: 0 }).toEqual({ ...tsState, retry_in: 0 });
  });
});
