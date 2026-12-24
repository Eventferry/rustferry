import { randomBytes } from "node:crypto";
import { Kafka, logLevel } from "kafkajs";
import { Pool } from "pg";

export function pgUrl(): string {
  const url = process.env.PG_URL;
  if (!url) throw new Error("PG_URL not set (global setup did not run?)");
  return url;
}

export function newPool(): Pool {
  return new Pool({ connectionString: pgUrl() });
}

export function brokers(): string[] {
  const b = process.env.KAFKA_BROKERS;
  if (!b) throw new Error("KAFKA_BROKERS not set");
  // kafkajs wants host:port without a scheme.
  return [b.includes("://") ? b.split("://")[1]! : b];
}

/** Unique identifier, so that test files running side by side never share a table, topic or group. */
export function uniqueName(prefix: string): string {
  return `${prefix}_${randomBytes(6).toString("hex")}`;
}

/** Pre-create a topic (Redpanda does not auto-create on produce here). */
export async function createTopic(
  topic: string,
  partitions = 1,
  configEntries: { name: string; value: string }[] = [],
): Promise<void> {
  const kafka = new Kafka({ clientId: uniqueName("admin"), brokers: brokers(), logLevel: logLevel.NOTHING });
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      topics: [{ topic, numPartitions: partitions, configEntries }],
      waitForLeaders: true,
      timeout: 30_000, // kafkajs waits 5 s by default, too short on a busy machine
    });
  } finally {
    await admin.disconnect();
  }
}

export interface ConsumedMessage {
  key: string | null;
  value: Buffer;
  headers: Record<string, string>;
  partition: number;
}

/**
 * Subscribe from the beginning and collect at least `count` messages (or time out).
 * After the count is reached it keeps listening for `settleMs`, so that a duplicate
 * published late still shows up in the result.
 */
export async function collectMessages(
  topic: string,
  count: number,
  timeoutMs = 20_000,
  settleMs = 0,
): Promise<ConsumedMessage[]> {
  const kafka = new Kafka({ clientId: uniqueName("it"), brokers: brokers(), logLevel: logLevel.NOTHING });
  const consumer = kafka.consumer({ groupId: uniqueName("itg") });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  const out: ConsumedMessage[] = [];
  try {
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`timed out waiting for ${count} msg(s) on ${topic}, got ${out.length}`)),
        timeoutMs,
      );
      let settling = false;
      void consumer.run({
        eachMessage: async ({ message, partition }) => {
          out.push({
            key: message.key ? message.key.toString() : null,
            value: message.value ?? Buffer.alloc(0),
            headers: Object.fromEntries(
              Object.entries(message.headers ?? {}).map(([k, v]) => [k, v == null ? "" : v.toString()]),
            ),
            partition,
          });
          if (out.length >= count && !settling) {
            settling = true;
            clearTimeout(timer);
            setTimeout(resolve, settleMs);
          }
        },
      });
    });
  } finally {
    await consumer.disconnect();
  }
  return out;
}

/** A fixed, valid UUID per index, so that two tables hold the same message ids. */
export function uuid(n: number): string {
  return `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
}

/** What must be equal about the messages of two topics, by message id. */
export function byMessageId(messages: ConsumedMessage[]): Record<string, unknown> {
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

/**
 * Payloads as raw JSON text, so that each side parses and writes a number exactly as it was stored.
 * Left out on purpose: integers beyond +-(2^53 - 1). Rust keeps them exact, TypeScript rounds them
 * to a double; that difference is deliberate. `1e400` is left out as well (JavaScript reads
 * Infinity, Rust dead-letters the row), and so is `\u0000`, which jsonb refuses.
 */
export const CORPUS = [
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
