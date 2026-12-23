# Changelog

All notable changes to this crate are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate follows [Semantic Versioning](https://semver.org/).

## [0.1.0] - Unreleased

First release. A Rust relay for the eventferry outbox, interchangeable with the `@eventferry/*` npm packages.

### Added

- `Relay` with batching, retries with backoff, an error taxonomy, a dead-letter topic, hooks and a clean shutdown (`run_until`).
- Logging through `tracing`, without the payload: a warning for every failed publish, an error for every record marked `dead`.
- The fence rule: when another producer takes over the `transactional_id`, the relay puts its records back without counting an attempt and ends with an error.
- Postgres (`postgres` feature): `PostgresStore` with transactional `enqueue`, `FOR UPDATE SKIP LOCKED` claims and `purge_done`; `PostgresNotifyWaker` for `LISTEN`/`NOTIFY` wake-ups; the SQL for the table, the notify trigger and the retention index, identical to the TypeScript output.
- Kafka (`kafka` feature): `KafkaPublisher` on librdkafka with idempotent and optional transactional producers, optional recovery from a fence, and isolation of bad records, so that they do not take the rest of their batch with them. `kafka-ssl`, `kafka-ssl-vendored` and `kafka-zstd` pass TLS, SCRAM and zstd through to librdkafka.
- Cross-tests in `interop/` that run the crate next to the published npm packages on one Postgres and one Redpanda.
- Six deliberate differences from the TypeScript relay, listed in the README: integers above 2^53 keep every digit, `dlq-error-class` holds Rust names, `dlq-error-stack` is not sent, headers are in alphabetical order, JSON that cannot be decoded marks its row `dead`, and the fence rule above.
