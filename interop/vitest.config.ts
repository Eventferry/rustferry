import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    globalSetup: ["./containers.ts"],
    include: ["interop.test.ts"],
    // macOS writes `._*` side files on exFAT disks; they must never be picked up as tests.
    exclude: ["**/node_modules/**", "**/._*"],
    testTimeout: 180_000,
    hookTimeout: 300_000,
    // One Redpanda and one Postgres serve the whole file; its tests run one after another.
    fileParallelism: false,
  },
});
