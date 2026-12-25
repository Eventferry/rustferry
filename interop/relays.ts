import { spawn, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { Relay, type Logger, type OutboxStore } from "@eventferry/core";
import { KafkaPublisher } from "@eventferry/kafka";
import type { Pool } from "pg";
import { brokers } from "./helpers.js";

/** The Rust side: the `interop` example binary, built by `cargo build --example interop`. */
export function rustBin(): string {
  const bin = process.env.EVENTFERRY_INTEROP_BIN;
  if (!bin) {
    throw new Error(
      "EVENTFERRY_INTEROP_BIN is not set. Build the binary with " +
        "`cargo build --example interop --features postgres,mysql,mssql,kafka` and point the variable at it; " +
        "these tests never skip the Rust side.",
    );
  }
  if (!existsSync(bin)) throw new Error(`EVENTFERRY_INTEROP_BIN does not exist: ${bin}`);
  return bin;
}

const STDERR_TAIL_BYTES = 4_000;
const STOP_TIMEOUT_MS = 30_000;

/** A relay under test that can explain itself when a table does not drain. */
export interface RunningRelay {
  name: string;
  /** Only the in-process TypeScript relay has to be started. */
  start?(): Promise<void>;
  /** Set once the relay died or reported something that should end the test. */
  failure(): Error | undefined;
  /** The end of what the relay logged. */
  log(): string;
  /** Ends the relay gracefully and returns the record ids it published. Safe to call twice. */
  stop(): Promise<number[]>;
}

/**
 * Runs the binary to completion with `stdin`; resolves with its stdout. For `ddl` and `enqueue`.
 * `url` selects the database, by its scheme or as a connection string of SQL Server.
 */
export function rust(url: string, args: string[], stdin = ""): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(rustBin(), args, { env: { ...process.env, DATABASE_URL: url }, stdio: ["pipe", "pipe", "pipe"] });
    const out: Buffer[] = [];
    const err: Buffer[] = [];
    child.stdout.on("data", (c: Buffer) => out.push(c));
    child.stderr.on("data", (c: Buffer) => err.push(c));
    // A child that exits at once closes stdin under us (EPIPE); its exit code tells the story.
    child.stdin.on("error", () => undefined);
    child.on("error", reject);
    child.on("close", (code) =>
      code === 0
        ? resolve(Buffer.concat(out).toString("utf8"))
        : reject(new Error(`interop ${args.join(" ")} exited with ${code}: ${Buffer.concat(err)}`)),
    );
    child.stdin.end(stdin);
  });
}

/** Starts `interop relay` now. It ends by itself when the table is drained, or on `stop()`. */
export function startRustRelay(url: string, table: string, dlqTopic: string): RunningRelay {
  const args = ["relay", table, dlqTopic];
  const child: ChildProcess = spawn(rustBin(), args, {
    env: { ...process.env, DATABASE_URL: url },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  let failure: Error | undefined;
  let killed = false;
  child.stdout!.on("data", (c: Buffer) => (stdout += c.toString("utf8")));
  child.stderr!.on("data", (c: Buffer) => (stderr = (stderr + c.toString("utf8")).slice(-STDERR_TAIL_BYTES)));

  const exited = new Promise<number[]>((resolve, reject) => {
    child.on("error", reject);
    child.on("close", (code, signal) => {
      if (killed) {
        failure = new Error(`interop ${args.join(" ")} did not stop within ${STOP_TIMEOUT_MS} ms of SIGINT and was killed`);
      } else if (code !== 0) {
        failure = new Error(`interop ${args.join(" ")} exited with ${code ?? signal}`);
      }
      if (failure) return reject(failure);
      const last = stdout.trim().split("\n").at(-1) ?? "";
      resolve((JSON.parse(last) as { published: number[] }).published);
    });
  });
  // Whoever never calls stop() must not cause an unhandled rejection after the test.
  exited.catch(() => undefined);

  let stopping: Promise<number[]> | undefined;
  return {
    name: "Rust relay",
    failure: () => failure,
    log: () => stderr,
    stop() {
      stopping ??= (async () => {
        const timer = setTimeout(() => {
          killed = true;
          child.kill("SIGKILL");
        }, STOP_TIMEOUT_MS);
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGINT");
        try {
          return await exited;
        } catch (e) {
          throw new Error(`${(e as Error).message}\nstderr of the Rust relay:\n${stderr}`);
        } finally {
          clearTimeout(timer);
        }
      })();
      return stopping;
    },
  };
}

/** The published TypeScript relay, running in this process. */
export function tsRelay(store: OutboxStore, dlqTopic: string): RunningRelay & { start(): Promise<void> } {
  const published: number[] = [];
  const problems: string[] = [];
  const note = (level: string) => (msg: string, meta?: Record<string, unknown>) => {
    problems.push(`${level} ${msg} ${meta ? JSON.stringify(meta) : ""}`.trim());
  };
  const logger: Logger = { debug: () => undefined, info: () => undefined, warn: note("warn"), error: note("error") };
  const relay = new Relay({
    store,
    publisher: new KafkaPublisher({ brokers: brokers() }),
    batchSize: 10,
    pollIntervalMs: 100,
    dlq: { topic: dlqTopic },
    logger,
    hooks: {
      onPublished: (result) => {
        published.push(Number(result.recordId));
      },
      onError: (error) => note("onError")(error.message),
    },
  });
  let stopped = false;
  return {
    name: "TypeScript relay",
    start: () => relay.start(),
    failure: () => undefined,
    log: () => problems.slice(-20).join("\n"),
    async stop() {
      if (!stopped) {
        stopped = true;
        await relay.stop();
      }
      return published;
    },
  };
}

/**
 * Waits until no row of `table` is pending, processing or failed. If a relay dies, or the
 * time runs out, the error says what the relays logged.
 */
export async function drained(pool: Pool, table: string, relays: RunningRelay[], timeoutMs = 120_000): Promise<void> {
  await until(`${table} to drain`, relays, timeoutMs, async () => {
    const res = await pool.query(`SELECT count(*)::int AS open FROM ${table} WHERE status IN (0, 1, 3)`);
    return (res.rows[0] as { open: number }).open === 0;
  });
}

/** Polls `done` every 100 ms; see `drained` for how a failure is reported. */
export async function until(
  what: string,
  relays: RunningRelay[],
  timeoutMs: number,
  done: () => Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    for (const r of relays) {
      const failure = r.failure();
      if (failure) throw new Error(`${failure.message}\n${r.name} log:\n${r.log()}`);
    }
    if (await done()) return;
    if (Date.now() > deadline) {
      const logs = relays.map((r) => `${r.name} log:\n${r.log() || "(nothing)"}`).join("\n");
      throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}\n${logs}`);
    }
    await new Promise((r) => setTimeout(r, 100));
  }
}
