# Changelog

What changes in each release of Varde. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the API or the
schema; the release's section says what changed and what to do about it.

## [Unreleased]

## [0.1.0] - 2026-12-12

The first release. Varde is a Postgres-native durable task queue for Java 25, Postgres 17+,
Spring Boot 4 and Jackson 3.

### Added

- `varde-core`: the engine and public API. Tasks are pushed with a plain `INSERT` in the caller's
  transaction and run on virtual threads, with `FIFO` and 64-shard `SINGULAR` ordering, retries with
  backoff, dead letters, `task.onCommit(...)` for domain writes that commit with completion,
  `cancelPending`, batch-step `Pipeline`s, `TopicExtension`s with `NodeTaskLimit`, per-outcome
  retention, daily partitions, several queues in one database (`schema`), and `VardeAdmin` for
  operators.
- `varde-spring-boot-starter`: Spring Boot 4 auto-configuration under `varde.*`, `@Transactional`
  push binding, a dedicated heartbeat pool, Micrometer metrics and an Actuator health indicator.
- `varde-junit`: `VardeExtension` on an embedded Postgres, `VardeTester` (`drain`, `claimOnly`,
  `deliverTwice`, `advanceClock`, push assertions), manual processing for race-free assertions,
  `@VardeTest` for Spring Boot tests, and `TestTask` for tests without a database.
- `varde-micrometer`: task counters and timers, Observation tracing from push to execution, and
  queue-depth gauges.
- `varde-crypto`: AES-256-GCM envelope encryption of payloads, headers and identifiers, per-subject
  identifier tokens, error scrubbing, and crypto-shredding.
- `varde-recurring`: cron and fixed-rate schedules stored in `varde.schedule`.
- `varde-feed`, with `varde-feed-web`, `varde-feed-kafka`, `varde-feed-rabbitmq`, `varde-feed-sqs`
  and `varde-feed-test`: durable feed reading with Postgres-backed cursors, filtering, direct DB
  writes, task routing, replays and TCKs for custom sources.
- `varde-resilience`: `RateLimit` and `CircuitBreaker` topic extensions.
- `varde-ui`: an admin HTTP API and web dashboard for every `VardeAdmin` action.
- `varde-bom`: a BOM that aligns the module versions.

[Unreleased]: https://github.com/khopland/varde/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/khopland/varde/releases/tag/v0.1.0
