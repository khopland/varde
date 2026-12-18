# Configuration

Every property has an equivalent on `Varde.Builder`, `VardeFeeds.Builder` or `VardeFlows.Builder`. To reach the builder
from Spring, define a `VardeConfigurer` bean.

## Engine

| Property | Default | Description |
|---|---|---|
| `varde.enabled` | `true` | Turn the auto-configuration off |
| `varde.auto-start` | `true` | Start the engine with the application |
| `varde.data-source` | unset | Bean name of the `DataSource` to use; see [below](#several-data-sources) |
| `varde.schema` | `varde` | Postgres schema for Varde's tables; see [below](#several-queues-in-one-database) |
| `varde.migrate-schema` | `true` | Create the schema on startup; see [below](#schema-migration) |
| `varde.node-name` | `varde-<pid>` | Name shown in `varde.node` |
| `varde.synchronous-commit` | `true` | `false` trades the flush on each commit for throughput. A Postgres crash can lose the latest commits |
| `varde.listen-notifications` | `true` | Wake workers across nodes with `LISTEN/NOTIFY` |
| `varde.max-db-in-flight` | `16` | Most database operations workers run at once |
| `varde.max-payload-bytes` | `0` | Refuse larger payloads on push (`0` means no limit) |
| `varde.mdc-headers` | `[]` | SLF4J MDC keys carried from push to handler |
| `varde.start-new-topics-paused` | `false` | Create new topics paused |
| `varde.heartbeat-interval` | `5s` | How often a node renews its lease |
| `varde.node-lease` | `30s` | How long until other nodes take over a silent node's tasks; at least twice the heartbeat interval |
| `varde.dedicated-heartbeat-pool` | `true` | Give heartbeats their own two connections |
| `varde.node-retention` | `7d` | How long rows of stopped nodes are kept |
| `varde.shutdown-drain-timeout` | `30s` | How long shutdown waits for running handlers |
| `varde.reindex-interval` | `1d` | How often bloated `run_queue` indexes are rebuilt concurrently (`0` turns it off); at most one bloated index is rebuilt per pass |
| `varde.reindex-bloat-threshold` | `0.7` | Estimated dead space at which an index of at least 64 MiB is rebuilt |

## Topics

| Property | Default | Description |
|---|---|---|
| `varde.processing.enabled` | `true` | `false` makes a push-only node |
| `varde.processing.include`, `.exclude` | `[]` | Topic names or `*` patterns this deployment runs; `exclude` wins |
| `varde.defaults.*` | unset | Defaults for every topic, applied before the handler's `configure(...)` |
| `varde.topics.<name>.*` | unset | Overrides for one topic, applied after it |

Both take `ordering`, `concurrency`, `batch-size`, `batch-deadline`, `poll-interval`, `listening-poll-interval`,
`synchronous-commit`, `start-paused`, `replaceable`, `settings-version`, `retry.*` (`initial-delay`, `max-delay`, `multiplier`,
`jitter`, `max-attempts`, `budget`, `forever`), `retention.*` (`succeeded`, `filtered`, `cancelled`, `expired`,
`discarded`, `dead-letters`), `dead-letter-auto-revive.*` (`enabled`, `after`, `max-revives`, `forever`) and `health.*`
(`enabled`, `max-failure-rate`, `max-idle-time`, `failure-window`, `min-samples`). Set `enabled=false` on a topic to
turn off an inherited default.

A name or pattern that matches no topic fails at startup, as it does for feeds and workflows.

## Modules

| Property | Default | Description |
|---|---|---|
| `varde.metrics.queue-gauges-enabled` | `true` | Publish queue, feed and workflow gauges |
| `varde.metrics.queue-refresh-interval` | `10s` | Base delay between background gauge refreshes |
| `varde.metrics.queue-query-timeout` | `5s` | Per-query JDBC timeout for background gauge refreshes |
| `varde.metrics.queue-backoff-factor` | `2.0` | Adaptive delay multiplier (`max(refresh-interval, last-duration * factor)`) |
| `varde.metrics.queue-max-refresh-interval` | `5m` | Ceiling for adaptive and error backoff between gauge refreshes |
| `varde.admin.enabled` | `false` | Serve the [admin endpoints](operations.md#http-endpoints) from your own Spring MVC application |
| `varde.admin.path` | `/varde/admin` | Their base path |
| `varde.ui.enabled` | `false` | Start the [dashboard](operations.md#dashboard-varde-ui) |
| `varde.ui.host`, `varde.ui.port` | `127.0.0.1`, `8085` | Where it listens |
| `varde.ui.bearer-token` | unset | Token for its API; needed for any action, and to listen on other addresses |
| `varde.ui.allowed-hosts` | empty | Further hosts it is [opened at](operations.md#dashboard-varde-ui), such as `varde.example.com`; needed behind a proxy and with the host `0.0.0.0` or `::` |
| `varde.recurring.enabled` | `true` | Run `RecurringSchedule` beans |
| `varde.recurring.prune-unregistered` | `false` | Delete stored schedules that have no bean |
| `varde.feed.enabled` | `true` | Configure `VardeFeeds` |
| `varde.feed.auto-start` | `true` | Start polling with the engine |
| `varde.feed.start-new-feeds-paused` | `false` | Create new feeds paused |
| `varde.feed.keeper-interval` | `1m` | How often to look for new partitions and delete published events past their retention |
| `varde.feed.defaults.*`, `varde.feed.feeds.<name>.*` | unset | `page-size`, `poll-interval`, `concurrency`, `poison-policy`, `start-paused`, `dedup-retention` |
| `varde.flow.enabled` | `true` | Configure `VardeFlows` |
| `varde.flow.run-prune-interval` | `1h` | How often expired runs are deleted |
| `varde.flow.defaults.*`, `varde.flow.workflows.<name>.*` | unset | `concurrency`, `activation-deadline`, `retention`, `version`, `key-uniqueness`, `key-uniqueness-duration`, `retry.*` |
| `varde.crypto.enabled` | `true` | Configure `VardeCrypto` when keys are set |
| `varde.crypto.keks.<id>` | unset | Base64 key encryption keys of 32 bytes |
| `varde.crypto.active-kek-id` | the only KEK | KEK for new subject keys; required with more than one |
| `varde.crypto.subject-hash-key` | unset | Base64 key of at least 32 bytes that hashes subject ids |
| `varde.crypto.on-shredded` | `cancel` | `cancel` or `dead-letter` tasks of a shredded subject |

`varde.recurring`, `varde.feed`, `varde.flow` and `varde.crypto` each have a `migrate-schema` that follows
`varde.migrate-schema` unless you set it.

## Schema migration

With `varde.migrate-schema=true` Varde creates its schema and tables on startup and records the version in
`varde.schema_version`. To do it yourself, set it to `false` and use one of these for the core schema:

- **Flyway:** add `SchemaMigrator.FLYWAY_LOCATION` to the locations.
- **Liquibase:** include `SchemaMigrator.LIQUIBASE_CHANGELOG`.
- **Other tools, or another schema name:** run the DDL from `SchemaMigrator.script(SqlSchema.of("orders_q"))`. The bundled
  scripts name `varde` directly, so Flyway and Liquibase only work for the default schema.

The other modules ship their own scripts under `io/github/khopland/varde/<module>/db`. Each is numbered `V001` too, so
they can't share one Flyway history with the core. Copy them into your own migrations, or leave `migrate-schema` on for
those modules.

Once the tables exist, the engine needs no DDL rights. Set `varde.reindex-interval=0` if its role doesn't own the indexes.

## Several queues in one database

`varde.schema=orders_q`, or `Varde.builder(ds).schema("orders_q")`, puts every table in that schema. Engines with different
schemas have their own tables, locks and notification channels, and never see each other's tasks. The other modules
follow the engine's schema. Only in plain Java do you pass it to `PostgresKeyStore` yourself.

## Several data sources

With more than one `DataSource` bean, annotate Varde's with `@VardeDataSource` or name it in `varde.data-source`.
Otherwise Varde uses the primary one. A push joins your `@Transactional` only if that transaction is on Varde's data
source.

## JDBC settings

- Keep server-side prepared statements on: leave `prepareThreshold` at 5 and `preparedStatementCacheQueries` at 256 or
  more. Lowering the threshold to 1 made no measurable difference.
- Behind PgBouncer in transaction mode you need version 1.21 or later with `max_prepared_statements` set. On older
  versions, set `prepareThreshold=0`.
