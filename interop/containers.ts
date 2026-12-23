import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { RedpandaContainer, type StartedRedpandaContainer } from "@testcontainers/redpanda";

let pg: StartedPostgreSqlContainer | undefined;
let redpanda: StartedRedpandaContainer | undefined;

// Pinned instead of `latest`, so that a run on another day talks to the same broker.
const POSTGRES_IMAGE = "postgres:16-alpine";
const REDPANDA_IMAGE = "redpandadata/redpanda:v26.3.2";

/**
 * testcontainers reads the port bindings once, right after the start, and throws this when a
 * port is not published yet (build/utils/bound-ports.js). It is a race, so only this error
 * is tried again; any other one is thrown at once.
 */
const PORT_RACE = "No host port found for host IP";

async function startWithRetry<T>(start: () => Promise<T>, attempts = 3): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await start();
    } catch (e) {
      if (attempt >= attempts || !(e instanceof Error && e.message.includes(PORT_RACE))) throw e;
    }
  }
}

/** vitest global setup: one Postgres and one Redpanda for the whole run. */
export async function setup(): Promise<void> {
  pg = await startWithRetry(() => new PostgreSqlContainer(POSTGRES_IMAGE).start());
  try {
    redpanda = await startWithRetry(() => new RedpandaContainer(REDPANDA_IMAGE).start());
  } catch (e) {
    await pg.stop(); // teardown does not run when setup throws
    pg = undefined;
    throw e;
  }

  // Topics are created by the tests. With auto-creation on, a record for a topic that does not
  // exist yet would just work; with it off, it fails as retriable until the topic appears.
  const config = await redpanda.exec(["rpk", "cluster", "config", "set", "auto_create_topics_enabled", "false"]);
  if (config.exitCode !== 0) throw new Error(`rpk cluster config set failed: ${config.output}`);

  process.env.PG_URL = pg.getConnectionUri();
  process.env.KAFKA_BROKERS = redpanda.getBootstrapServers();
}

export async function teardown(): Promise<void> {
  await redpanda?.stop();
  await pg?.stop();
}
