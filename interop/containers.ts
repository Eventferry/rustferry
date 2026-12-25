import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { RedpandaContainer } from "@testcontainers/redpanda";
import mssql from "mssql";
import { createConnection } from "mysql2/promise";
import { randomBytes } from "node:crypto";
import { GenericContainer, type StartedTestContainer } from "testcontainers";

let started: StartedTestContainer[] = [];

// Pinned instead of `latest`, so that a run on another day talks to the same broker.
const POSTGRES_IMAGE = "postgres:16-alpine";
const REDPANDA_IMAGE = "redpandadata/redpanda:v26.3.2";
const MYSQL_IMAGE = "mysql:8.0";
const MARIADB_IMAGE = "mariadb:10.11";
// Microsoft pins by cumulative update; this tag is the newest one of SQL Server 2022.
const MSSQL_IMAGE = "mcr.microsoft.com/mssql/server:2022-latest";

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

/**
 * Starts MySQL or MariaDB and returns its URL. The server runs in UTC+3: mysql2 sessions are in the
 * server's zone and sqlx sessions in UTC, and the two relays must still agree on the time.
 */
async function startMysql(image: string): Promise<string> {
  const container = await startWithRetry(() =>
    new GenericContainer(image)
      .withEnvironment({ MYSQL_ALLOW_EMPTY_PASSWORD: "1", MYSQL_DATABASE: "test" })
      .withCommand(["--default-time-zone=+03:00"])
      .withExposedPorts(3306)
      .withStartupTimeout(120_000) // the first start creates the database, slowly on a busy machine
      .start(),
  );
  started.push(container);
  const url = `mysql://root@${container.getHost()}:${container.getMappedPort(3306)}/test`;
  // The image first starts a temporary server without a port; only the real one answers here.
  const deadline = Date.now() + 120_000;
  for (;;) {
    try {
      const connection = await createConnection(url);
      await connection.end();
      return url;
    } catch (e) {
      if (Date.now() > deadline) throw e;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}

/** Starts SQL Server and returns a connection string that both drivers read. */
async function startMssql(): Promise<string> {
  const password = `Aa1!${randomBytes(12).toString("hex")}`; // the server wants all four kinds
  const container = await startWithRetry(() =>
    new GenericContainer(MSSQL_IMAGE)
      .withEnvironment({
        ACCEPT_EULA: "Y",
        MSSQL_SA_PASSWORD: password,
        MSSQL_MEMORY_LIMIT_MB: "2048",
        TZ: "Europe/Istanbul", // not UTC: both relays must use the server's UTC clock
      })
      .withExposedPorts(1433)
      .withStartupTimeout(120_000)
      .start(),
  );
  started.push(container);
  const url =
    `Server=${container.getHost()},${container.getMappedPort(1433)};Database=master;` +
    `User Id=sa;Password=${password};Encrypt=false;TrustServerCertificate=true`;
  // The port is open before the server can log anyone in.
  const deadline = Date.now() + 120_000;
  for (;;) {
    try {
      const pool = await new mssql.ConnectionPool(url).connect();
      await pool.request().batch("CREATE SCHEMA sales");
      await pool.close();
      return url;
    } catch (e) {
      if (Date.now() > deadline) throw e;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}

async function startPostgres(): Promise<string> {
  const pg = await startWithRetry(() => new PostgreSqlContainer(POSTGRES_IMAGE).start());
  started.push(pg);
  return pg.getConnectionUri();
}

async function startRedpanda(): Promise<string> {
  const redpanda = await startWithRetry(() => new RedpandaContainer(REDPANDA_IMAGE).start());
  started.push(redpanda);
  // Topics are created by the tests. With auto-creation on, a record for a topic that does not
  // exist yet would just work; with it off, it fails as retriable until the topic appears.
  const config = await redpanda.exec(["rpk", "cluster", "config", "set", "auto_create_topics_enabled", "false"]);
  if (config.exitCode !== 0) throw new Error(`rpk cluster config set failed: ${config.output}`);
  return redpanda.getBootstrapServers();
}

/** vitest global setup: one container of each kind for the whole run. */
export async function setup(): Promise<void> {
  const results = await Promise.allSettled([
    startPostgres(),
    startMysql(MYSQL_IMAGE),
    startMysql(MARIADB_IMAGE),
    startMssql(),
    startRedpanda(),
  ]);
  const failed = results.find((r) => r.status === "rejected");
  if (failed) {
    await teardown(); // vitest does not call it when setup throws
    throw failed.reason;
  }
  const names = ["PG_URL", "MYSQL_URL", "MARIADB_URL", "MSSQL_URL", "KAFKA_BROKERS"];
  results.forEach((r, i) => (process.env[names[i]!] = (r as PromiseFulfilledResult<string>).value));
}

export async function teardown(): Promise<void> {
  await Promise.all(started.map((container) => container.stop()));
  started = [];
}
