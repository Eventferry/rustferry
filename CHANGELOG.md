# Changelog

All notable changes to this crate are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate follows [Semantic Versioning](https://semver.org/).
An entry that can break your code starts with **Breaking:**.

## [0.2.3] - 2026-12-28

### Changed

- The crate's homepage is the new [guide](https://eventferry.github.io/eventferry/rust/). The README and the API docs link to it.

## [0.2.2] - 2026-12-25

### Added

- SQL Server 2016 SP1 and later (`mssql` feature, on `tiberius` 0.13): `MssqlStore` with transactional `enqueue`, claims, acknowledgements and `purge_done`; the SQL for the table and the retention index, identical to the TypeScript output. Relays of both kinds can share one table; use `@eventferry/mssql` 1.2.8 or later next to it, because the claims of older versions wait for every open transaction that has written an event. Tested on SQL Server 2022.
- The cross-tests in `interop/` also run on SQL Server.

## [0.2.1] - 2026-12-25

### Added

- `KafkaAdmin::ensure_topics` creates missing topics and, with `TopicSpec::grow_partitions`, adds partitions to existing ones.
- `KafkaConfig::validate_topics`: topics that must exist when the publisher connects. The check names every missing one, before the publisher takes over its `transactional_id`.
- `KafkaAdmin::health_check` for readiness endpoints.

## [0.2.0] - 2026-12-24

### Added

- MySQL 8.0.1+ and MariaDB 10.6+ (`mysql` feature): `MysqlStore` with transactional `enqueue`, claims, acknowledgements and `purge_done`; the SQL for the table and the retention index, identical to the TypeScript output. Relays of both kinds can share one table; use `@eventferry/mysql` 3.5.1 or later next to it, because older versions can break the order inside an aggregate.
- The cross-tests in `interop/` also run on MySQL and MariaDB.

## [0.1.0] - 2026-12-24

First release. A Rust relay for the eventferry outbox, interchangeable with the `@eventferry/*` npm packages.

### Added

- `Relay` with batching, retries with backoff, an error taxonomy, a dead-letter topic, hooks and a clean shutdown (`run_until`).
- Logging through `tracing`, without the payload: a warning for every failed publish, an error for every record marked `dead`.
- The fence rule: when another producer takes over the `transactional_id`, the relay puts its records back without counting an attempt and ends with an error.
- Postgres (`postgres` feature): `PostgresStore` with transactional `enqueue`, `FOR UPDATE SKIP LOCKED` claims and `purge_done`; `PostgresNotifyWaker` for `LISTEN`/`NOTIFY` wake-ups; the SQL for the table, the notify trigger and the retention index, identical to the TypeScript output.
- Kafka (`kafka` feature): `KafkaPublisher` on librdkafka with idempotent and optional transactional producers, optional recovery from a fence, and isolation of bad records, so that they do not take the rest of their batch with them. `kafka-ssl`, `kafka-ssl-vendored` and `kafka-zstd` pass TLS, SCRAM and zstd through to librdkafka.
- Cross-tests in `interop/` that run the crate next to the published npm packages on one Postgres and one Redpanda.
- Five deliberate differences from the TypeScript relay, listed in the README: integers above 2^53 keep every digit, `dlq-error-class` holds Rust names, `dlq-error-stack` is not sent, headers are in alphabetical order, and JSON that cannot be decoded marks its row `dead`.
