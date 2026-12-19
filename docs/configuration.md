# Configuration

Every property has an equivalent on `Varde.Builder`, `VardeFeeds.Builder` or `VardeWorkflows.Builder`. To reach those
builders from Spring, define a `VardeConfigurer`, `VardeFeedConfigurer` or `VardeFlowConfigurer` bean. They run after the
properties are applied, in `@Order`.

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
| `varde.health.max-total-queue-size` | unset | Maximum total live tasks (`ready + active + scheduled + suspended`) across all topics before `Varde.health()` reports `DEGRADED` |

## Topics

| Property | Default | Description |
|---|---|---|
| `varde.processing.enabled` | `true` | `false` makes a push-only node |
| `varde.processing.include`, `.exclude` | `[]` | Topic names or `*` patterns this deployment runs; `exclude` wins |
| `varde.defaults.*` | unset | Defaults for every topic, applied before the handler's `configure(...)` |
| `varde.topics.<name>.*` | unset | Overrides for one topic, applied after it |

Both take `ordering`, `lane-blocking`, `concurrency`, `batch-size`, `batch-deadline`, `poll-interval`, `listening-poll-interval`,
`synchronous-commit`, `start-paused`, `replaceable`, `settings-version`, `retry.*` (`initial-delay`, `max-delay`, `multiplier`,
`jitter`, `max-attempts`, `budget`, `forever`), `retention.*` (`succeeded`, `filtered`, `cancelled`, `expired`,
`discarded`, `dead-letters`), `dead-letter-auto-revive.*` (`enabled`, `after`, `max-revives`, `forever`) and `health.*`
(`enabled`, `max-failure-rate`, `max-idle-time`, `max-queue-size`, `failure-window`, `min-samples`). Set `enabled=false`
on a topic to turn off an inherited default.

A name or pattern that matches no topic fails at startup, as it does for feeds and workflows.

## Modules

| Property | Default | Description |
|---|---|---|
| `varde.metrics.queue-gauges-enabled` | `true` | Publish queue, feed and workflow gauges |
| `varde.metrics.queue-refresh-interval` | `10s` | Base delay between background gauge refreshes (at least `1s` for feed and workflow gauges) |
| `varde.metrics.queue-query-timeout` | `5s` | Per-query JDBC timeout for background gauge refreshes; `0` turns it off |
| `varde.metrics.queue-backoff-factor` | `4.0` | Adaptive delay multiplier (`max(refresh-interval, last-duration * factor)`) |
| `varde.metrics.queue-max-refresh-interval` | `5m` | Ceiling for adaptive and error backoff between gauge refreshes |
| `varde.admin.enabled` | `false` | Serve the [admin endpoints](operations.md#http-endpoints) from your own Spring MVC application |
| `varde.admin.path` | `/varde/admin` | Their base path |
| `varde.admin.query-timeout` | `10s` | Timeout for each query the admin endpoints run, as the dashboard's; `0` turns it off |
| `varde.ui.enabled` | `false` | Start the [dashboard](operations.md#dashboard-varde-ui) |
| `varde.ui.host`, `varde.ui.port` | `127.0.0.1`, `8085` | Where it listens |
| `varde.ui.bearer-token` | unset | Token for its API; needed for any action, and to listen on other addresses |
| `varde.ui.request-timeout` | `30s` | How long one dashboard API request may run before it is given up with 503 |
| `varde.ui.max-concurrent-requests` | `8` | Dashboard API requests served at once; another waits up to 2 s for a slot, then gets 503 |
| `varde.ui.allowed-hosts` | empty | Further hosts it is [opened at](operations.md#dashboard-varde-ui), such as `varde.example.com`; needed behind a proxy and with the host `0.0.0.0` or `::` |
| `varde.recurring.enabled` | `true` | Run `RecurringSchedule` beans |
| `varde.recurring.prune-unregistered` | `false` | Delete stored schedules that have no bean |
| `varde.feed.enabled` | `true` | Configure `VardeFeeds` |
| `varde.feed.auto-start` | `true` | Start polling with the engine |
| `varde.feed.start-new-feeds-paused` | `false` | Create new feeds paused |
| `varde.feed.keeper-interval` | `1m` | How often to look for new partitions and delete published events past their retention |
| `varde.feed.defaults.*`, `varde.feed.feeds.<name>.*` | unset | `page-size`, `poll-interval`, `concurrency`, `poison-policy`, `start-paused`, `dedup-retention`, `dedup-scope`, `health-on-error`, `health-grace-period`, `health-on-pause`, `pause-grace-period`, `max-consecutive-failures`, `retry.*` |
| `varde.workflow.enabled` | `true` | Configure `VardeWorkflows` |
| `varde.workflow.run-prune-interval` | `1h` | How often expired runs are deleted |
| `varde.workflow.defaults.*`, `varde.workflow.workflows.<name>.*` | unset | `concurrency`, `batch-size`, `step-concurrency`, `activation-deadline`, `retention`, `version`, `key-uniqueness`, `key-uniqueness-duration`, `retry.*` |

`varde.recurring`, `varde.feed` and `varde.workflow` each have a `migrate-schema` that follows
`varde.migrate-schema` unless you set it.

Each module binds its own properties bean, which you can inject: `VardeProperties` (`varde.*`), `VardeFeedProperties`
(`varde.feed.*`), `VardeWorkflowProperties` (`varde.workflow.*`), `VardeUiProperties` (`varde.ui.*`),
`VardeRecurringProperties` (`varde.recurring.*`), `VardeAdminProperties` (`varde.admin.*`) and
`VardeMetricsProperties` (`varde.metrics.*`). Feed enums such as `poison-policy` and `health-on-error` bind to their
types, so a misspelt value fails at startup and your IDE completes the values.

## Schema migration

With `varde.migrate-schema=true` Varde creates its schema and tables on startup and records the version in
`varde.schema_version`. To do it yourself, set it to `false` and use one of these for the core schema:

- **Flyway:** add `SchemaMigrator.FLYWAY_LOCATION` to the locations.
- **Liquibase:** include `SchemaMigrator.LIQUIBASE_CHANGELOG`.
- **Other tools, or another schema name:** run the DDL from `SchemaMigrator.script(SqlSchema.of("orders_q"))`. The bundled
  scripts name `varde` directly, so Flyway and Liquibase only work for the default schema.

`varde-feed`, `varde-workflow` and `varde-recurring` package their tables the same way, on `VardeFeeds`, `VardeWorkflows` and
`VardeScheduler`: `FLYWAY_LOCATION`, `LIQUIBASE_CHANGELOG`, `scriptNames()`, `script(SqlSchema)` and
`migrate(DataSource, schema)`. Turn the module's own migration off with `varde.<module>.migrate-schema=false`.

| Module | Flyway location | Liquibase changelog |
|---|---|---|
| core | `classpath:io/github/khopland/varde/db` | `io/github/khopland/varde/db/liquibase/varde-changelog.xml` |
| `varde-feed` | `classpath:io/github/khopland/varde/feed/db` | `io/github/khopland/varde/feed/db/liquibase/varde-feed-changelog.xml` |
| `varde-workflow` | `classpath:io/github/khopland/varde/workflow/db` | `io/github/khopland/varde/workflow/db/liquibase/varde-workflow-changelog.xml` |
| `varde-recurring` | `classpath:io/github/khopland/varde/recurring/db` | `io/github/khopland/varde/recurring/db/liquibase/varde-recurring-changelog.xml` |

Include the module changelogs after the core's in Liquibase. Every module's scripts start at `V001`, so in Flyway give
each module an instance of its own with its own history table, after the core's:

```java
Flyway.configure().dataSource(ds).locations(SchemaMigrator.FLYWAY_LOCATION).load().migrate();
Flyway.configure().dataSource(ds).locations(VardeFeeds.FLYWAY_LOCATION)
    .table("varde_feed_schema_history").load().migrate();
```

As with the core, the bundled scripts name `varde`. For another schema, use `script(SqlSchema)` or
`migrate(dataSource, "orders_q")`, for example `VardeScheduler.migrate(dataSource, "orders_q")`.

Once the tables exist, the engine needs no DDL rights. Set `varde.reindex-interval=0` if its role doesn't own the indexes.

## Several queues in one database

`varde.schema=orders_q`, or `Varde.builder(ds).schema("orders_q")`, puts every table in that schema. Engines with different
schemas have their own tables, locks and notification channels, and never see each other's tasks. The other modules
follow the engine's schema.

## Several data sources

With more than one `DataSource` bean, annotate Varde's with `@VardeDataSource` or name it in `varde.data-source`.
Otherwise Varde uses the primary one. A push joins your `@Transactional` only if that transaction is on Varde's data
source.

## JDBC settings

- Keep server-side prepared statements on: leave `prepareThreshold` at 5 and `preparedStatementCacheQueries` at 256 or
  more. Lowering the threshold to 1 made no measurable difference.
- Behind PgBouncer in transaction mode you need version 1.21 or later with `max_prepared_statements` set. On older
  versions, set `prepareThreshold=0`.
