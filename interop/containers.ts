import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { RedpandaContainer, type StartedRedpandaContainer } from "@testcontainers/redpanda";

let pg: StartedPostgreSqlContainer | undefined;
let redpanda: StartedRedpandaContainer | undefined;

// Pinned instead of `latest`, so that a run on another day talks to the same broker.
const POSTGRES_IMAGE = "postgres:16-alpine";
const REDPANDA_IMAGE = "redpandadata/redpanda:v26.3.2";

/** vitest global setup: one Postgres and one Redpanda for the whole run. */
export async function setup(): Promise<void> {
  pg = await new PostgreSqlContainer(POSTGRES_IMAGE).start();
  redpanda = await new RedpandaContainer(REDPANDA_IMAGE).start();

  process.env.PG_URL = pg.getConnectionUri();
  process.env.KAFKA_BROKERS = redpanda.getBootstrapServers();
}

export async function teardown(): Promise<void> {
  await redpanda?.stop();
  await pg?.stop();
}
