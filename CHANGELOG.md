# Changelog

All notable changes to this crate are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate follows [Semantic Versioning](https://semver.org/).

## [0.1.0] - Unreleased

First release. A Rust relay for the eventferry outbox, interchangeable with the `@eventferry/*` npm packages.

### Added

- `Relay` with batching, retries with backoff, an error taxonomy, a dead-letter topic, hooks and a clean shutdown (`run_until`).
- Postgres (`postgres` feature): `PostgresStore` with transactional `enqueue`, `FOR UPDATE SKIP LOCKED` claims and `purge_done`; `PostgresNotifyWaker` for `LISTEN`/`NOTIFY` wake-ups; the SQL for the table, the notify trigger and the retention index, identical to the TypeScript output.
- Kafka (`kafka` feature): `KafkaPublisher` on librdkafka with idempotent and optional transactional producers, fence handling and poison-record isolation. `kafka-ssl`, `kafka-ssl-vendored` and `kafka-zstd` pass TLS, SCRAM and zstd through to librdkafka.
- Cross-tests in `interop/` that run the crate next to the published npm packages on one Postgres and one Redpanda.
- Five deliberate differences from the TypeScript relay, listed in the README.
