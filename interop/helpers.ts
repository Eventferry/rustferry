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

let seq = 0;
/** Unique identifier so shared-container tests never collide on table/topic/group. */
export function uniqueName(prefix: string): string {
  seq += 1;
  return `${prefix}_${Date.now().toString(36)}_${seq}`;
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
