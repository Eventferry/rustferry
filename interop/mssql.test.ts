import type { OutboxMessageInput } from "@eventferry/core";
import { MssqlStore, createMigrationSql, createRetentionIndexSql } from "@eventferry/mssql";
import mssql from "mssql";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CORPUS, byMessageId, collectMessages, createTopic, uniqueName, uuid } from "./helpers.js";
import { rust, startRustRelay, tsRelay, until, type RunningRelay } from "./relays.js";

type EnqueueInput = OutboxMessageInput & { traceId?: string };

/** The dead-letter topic and the Kafka side do not depend on the database: interop.test.ts has them. */
describe("eventferry Rust crate and @eventferry/mssql on SQL Server", () => {
  let url: string;
  let pool: mssql.ConnectionPool;
  beforeAll(async () => {
    url = process.env.MSSQL_URL!;
    pool = await new mssql.ConnectionPool(url).connect();
  });
  afterAll(() => pool.close());

  const query = async <T>(sql: string, values: Record<string, unknown> = {}): Promise<T[]> => {
    const request = pool.request();
    for (const [name, value] of Object.entries(values)) request.input(name, value);
    return (await request.query<T>(sql)).recordset ?? [];
  };

  async function newTable(prefix: string): Promise<string> {
    const table = uniqueName(prefix);
    await pool.request().batch(createMigrationSql(table));
    return table;
  }

  async function enqueue(library: "rust" | "ts", table: string, messages: EnqueueInput[]): Promise<void> {
    if (library === "rust") {
      await rust(url, ["enqueue", table], messages.map((m) => JSON.stringify(m)).join("\n") + "\n");
      return;
    }
    const store = new MssqlStore({ pool, table });
    const tx = new mssql.Transaction(pool);
    await tx.begin();
    for (const m of messages) await store.enqueue(tx, m);
    await tx.commit();
  }

  const relayOf = (library: "rust" | "ts", table: string, dlq: string): RunningRelay =>
    library === "rust" ? startRustRelay(url, table, dlq) : tsRelay(new MssqlStore({ pool, table }), dlq);

  const drained = (table: string, relays: RunningRelay[]) =>
    until(`${table} to drain`, relays, 120_000, async () => {
      const [row] = await query<{ open: number }>(
        `SELECT COUNT(*) AS [open] FROM ${table} WHERE status IN (0, 1, 3)`,
      );
      return row!.open === 0;
    });

  /** Runs one relay until its table is drained and returns the record ids it published. */
  async function drainWith(library: "rust" | "ts", table: string, dlq: string): Promise<number[]> {
    const relay = relayOf(library, table, dlq);
    try {
      await relay.start?.();
      await drained(table, [relay]);
      return await relay.stop();
    } finally {
      await relay.stop().catch(() => undefined);
    }
  }

  it("emits the same SQL", async () => {
    const table = uniqueName("orders_outbox");
    for (const schema of ["dbo", "sales"]) {
      expect(await rust(url, ["ddl", `${schema}.${table}`])).toBe(createMigrationSql(table, { schema }));
      expect(await rust(url, ["ddl", `${schema}.${table}`, "retention"])).toBe(createRetentionIndexSql(table, schema));
    }
  });

  it("stores identical rows", async () => {
    const messages: EnqueueInput[] = [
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
      // An empty key is a key, and must stay one in the table.
      { topic: "orders.keyed", aggregateType: "order", aggregateId: "order-3", key: "", payload: { id: 3 }, messageId: uuid(3) },
    ];
    const rows = async (library: "rust" | "ts") => {
      const table = await newTable(`orders_${library}`);
      await enqueue(library, table, messages);
      return query(
        `SELECT id, message_id, aggregate_type, aggregate_id, topic, [key], payload, headers, trace_id, status,
                attempts, next_retry_at, claimed_at, processed_at,
                IIF(ABS(DATEDIFF(SECOND, SYSUTCDATETIME(), created_at)) < 30, 1, 0) AS created_now
         FROM ${table} ORDER BY id`,
      );
    };
    const rustRows = await rows("rust");
    expect(rustRows).toHaveLength(messages.length);
    expect(rustRows).toEqual(await rows("ts"));
    expect(rustRows.every((r) => (r as { created_now: number }).created_now === 1)).toBe(true);
  });

  it("publishes identical messages", async () => {
    const run = async (library: "rust" | "ts") => {
      const [topic, dlq] = [uniqueName(`orders_${library}`), uniqueName(`dlq_${library}`)];
      await Promise.all([createTopic(topic, 12), createTopic(dlq)]);
      const table = await newTable(`orders_${library}`);
      const insert = (i: number, aggregate: string, key: string | null, payload: string, headers: object, abandoned = 0) =>
        query(
          `INSERT INTO ${table} (message_id, aggregate_type, aggregate_id, topic, [key], payload, headers, status, claimed_at)
           VALUES (@id, 'order', @aggregate, @topic, @key, @payload, @headers, @abandoned,
                   IIF(@abandoned = 1, DATEADD(SECOND, -61, SYSUTCDATETIME()), NULL))`,
          { id: uuid(i), aggregate, topic, key, payload, headers: JSON.stringify(headers), abandoned },
        );
      // SQL Server 2022 stores only objects and arrays.
      for (const [i, payload] of CORPUS.entries()) await insert(i, `corpus-${i}`, null, `{"v":${payload}}`, {});
      await insert(100, "keyed", "müşteri-ş😀", '{"n":1}', { "x-source": "checkout", "x-ünï": "ç" });
      await insert(101, "empty-key", "", '{"n":2}', {});
      // A row a dead relay left behind: `processing`, claimed 61 s ago (the timeout is 60 s).
      await insert(102, "abandoned", null, '{"n":3}', {}, 1);
      await insert(103, "half-emoji", "Ali 😀".slice(0, 5), '{"n":4}', {});

      const count = CORPUS.length + 4;
      expect(await drainWith(library, table, dlq)).toHaveLength(count);
      const messages = await collectMessages(topic, count, 60_000, 1_000);
      expect(messages).toHaveLength(count);
      return byMessageId(messages); // key, value bytes, headers, partition
    };
    expect(await run("rust")).toEqual(await run("ts"));
  });

  it("lets both relays drain one table without loss, duplicates or reordering", async () => {
    const [aggregates, perAggregate] = [40, 25];
    const total = aggregates * perAggregate;
    const [topic, dlq] = [uniqueName("orders_shared"), uniqueName("dlq_shared")];
    await Promise.all([createTopic(topic, 12), createTopic(dlq)]);
    const table = await newTable("orders_shared");
    // Row ids grow with `seq`, so the id order inside an aggregate is its sequence order.
    const rows = Array.from({ length: total }, (_, i) => {
      const [seq, agg] = [Math.floor(i / aggregates), i % aggregates];
      return { n: i, id: uuid(i), aggregate: `agg-${agg}`, payload: { agg, seq } };
    });
    await query(
      `INSERT INTO ${table} (message_id, aggregate_type, aggregate_id, topic, payload)
       SELECT id, 'order', aggregate, @topic, payload
       FROM OPENJSON(@rows) WITH (n INT, id NVARCHAR(64), aggregate NVARCHAR(128), payload NVARCHAR(MAX) AS JSON)
       ORDER BY n`,
      { rows: JSON.stringify(rows), topic },
    );

    // The TypeScript relay joins only when the Rust relay has finished a row, so that both
    // work on a nearly full table.
    const [rustRelay, ts] = [relayOf("rust", table, dlq), relayOf("ts", table, dlq)];
    try {
      await until("the Rust relay to finish a row", [rustRelay], 60_000, async () => {
        return (await query(`SELECT TOP (1) id FROM ${table} WHERE status = 2`)).length > 0;
      });
      await ts.start!();
      await drained(table, [rustRelay, ts]);
    } finally {
      await Promise.all([rustRelay.stop(), ts.stop()].map((p) => p.catch(() => undefined)));
    }
    const [rustIds, tsIds] = [await rustRelay.stop(), await ts.stop()];
    expect(rustIds.length).toBeGreaterThan(0);
    expect(tsIds.length).toBeGreaterThan(0);
    expect(rustIds.length + tsIds.length).toBe(total);
    expect(new Set([...rustIds, ...tsIds]).size).toBe(total); // no row published twice
    // Walking the rows in id order, the publishing relay must change often (batches alternate).
    const byRust = new Set(rustIds);
    const owners = [...rustIds, ...tsIds].sort((a, b) => a - b).map((id) => byRust.has(id));
    expect(owners.filter((owner, i) => i > 0 && owner !== owners[i - 1]).length).toBeGreaterThanOrEqual(10);

    const messages = await collectMessages(topic, total, 120_000, 3_000);
    expect(messages).toHaveLength(total);
    const sequences = new Map<string, number[]>();
    for (const m of messages) {
      const { seq } = JSON.parse(m.value.toString("utf8")) as { seq: number };
      const id = m.headers["aggregate-id"]!;
      sequences.set(id, [...(sequences.get(id) ?? []), seq]);
    }
    expect(sequences.size).toBe(aggregates);
    const inOrder = Array.from({ length: perAggregate }, (_, i) => i);
    for (const seq of sequences.values()) expect(seq).toEqual(inOrder);
    expect(await query(`SELECT status, COUNT(*) AS n FROM ${table} GROUP BY status`)).toEqual([{ status: 2, n: total }]);
  });

  it("neither side takes a row that the other has just claimed", async () => {
    const table = await newTable("orders_claimed");
    const message = (aggregateId: string) => ({ topic: "orders", aggregateType: "order", aggregateId, payload: {} });
    const claim = {
      rust: async () => JSON.parse(await rust(url, ["claim", table])) as number[],
      ts: async () => (await new MssqlStore({ pool, table }).claimBatch(1_000)).map((r) => Number(r.id)),
    };
    await enqueue("rust", table, [message("a")]);
    expect(await claim.rust()).toEqual([1]);
    expect(await claim.ts()).toEqual([]);
    await enqueue("ts", table, [message("b")]);
    expect(await claim.ts()).toEqual([2]);
    expect(await claim.rust()).toEqual([]);
  });

  it.each([
    { first: "rust", second: "ts" },
    { first: "ts", second: "rust" },
  ] as const)("a row that failed under the $first relay is finished by the $second relay", async ({ first, second }) => {
    const table = await newTable("orders_retry");
    // The topic does not exist yet, and the broker does not create it: a retriable failure.
    const [topic, dlq] = [uniqueName("orders_retry"), uniqueName("dlq_retry")];
    await createTopic(dlq);
    await enqueue(first, table, [1, 2].map((n) => ({ topic, aggregateType: "order", aggregateId: "order-1", payload: { n } })));
    const rows = () =>
      query<{ message_id: string; status: number; attempts: number; retry_in: number | null }>(
        `SELECT message_id, status, attempts, DATEDIFF(SECOND, SYSUTCDATETIME(), next_retry_at) AS retry_in FROM ${table} ORDER BY id`,
      );

    const relay = relayOf(first, table, dlq);
    try {
      await relay.start?.();
      await until("the first row to fail", [relay], 120_000, async () => (await rows())[0]!.attempts >= 1);
    } finally {
      await relay.stop().catch(() => undefined);
    }
    const [head, tail] = await rows();
    expect(head!.status).toBe(3);
    expect(Math.abs(head!.retry_in!)).toBeLessThan(31); // on the server's clock, whoever wrote it
    // The head row holds its successor back: it was never claimed.
    expect(tail).toMatchObject({ status: 0, attempts: 0, retry_in: null });

    await createTopic(topic);
    await drainWith(second, table, dlq);
    const done = await rows();
    expect(done.map((r) => [r.status, r.attempts])).toEqual([[2, head!.attempts], [2, 0]]);
    const published = await collectMessages(topic, 2, 60_000, 2_000);
    expect(published.map((m) => JSON.parse(m.value.toString("utf8")))).toEqual([{ n: 1 }, { n: 2 }]);
    expect(published.map((m) => m.headers["message-id"])).toEqual(done.map((r) => r.message_id));
  });
});
