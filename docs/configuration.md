# Configuration

Every property has an equivalent on `Varde.Builder`, `VardeFeeds.Builder` or `VardeWorkflows.Builder`. To reach those
builders from Spring, define a `VardeConfigurer`, `VardeFeedConfigurer` or `VardeWorkflowConfigurer` bean. They run after the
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
| `varde.synchronous-commit` | `true` | `false` trades the flush on each commit for throughput. A Postgres crash can lose the latest commits. See [what is flushed](tasks.md#options) |
| `varde.listen-notifications` | `true` | Wake workers across nodes with `LISTEN/NOTIFY` |
| `varde.listen-url` | unset | JDBC URL for the `LISTEN` connection, [behind PgBouncer](#jdbc-settings) |
| `varde.max-db-in-flight` | `16`, or the size of a smaller HikariCP or Agroal pool | Most database operations workers run at once |
| `varde.max-payload-bytes` | `0` | Refuse larger payloads on push (`0` means no limit) |
| `varde.mdc-headers` | `[]` | SLF4J MDC keys carried from push to handler |
| `varde.headers.propagate` | `[]` | Task headers that go along to follow-up tasks and workflows; see [tasks](tasks.md#headers-that-follow-the-work) |
| `varde.headers.mdc.<header>` | unset | MDC key for one of those headers. `tenant-id`, `correlation-id` and `actor-id` have one already |
| `varde.headers.baggage` | `[]` | Task headers to put in the [OpenTelemetry baggage](operations.md#tracing-with-opentelemetry-varde-opentelemetry), which is sent to the services a handler calls |
| `varde.start-new-topics-paused` | `false` | Create new topics paused |
| `varde.heartbeat-interval` | `5s` | How often a node renews its lease |
| `varde.node-lease` | `30s` | How long until other nodes take over a silent node's tasks; at least twice the heartbeat interval |
| `varde.debugging` | auto | Longer defaults for `node-lease` and for the deadlines of handlers and workflows, so that a handler can [wait at a breakpoint](tasks.md#breakpoints). Unset, they apply if a debugger started the JVM, or with DevTools if one can connect |
| `varde.dedicated-heartbeat-pool` | `true` | Give heartbeats their own two connections |
| `varde.node-retention` | `7d` | How long rows of stopped nodes are kept |
| `varde.batch-retention` | `30d` | How long batches are kept after they completed or were cancelled |
| `varde.admin-history-retention` | `30d` | How long the history of [who did what](operations.md#who-did-what) is kept; `0` writes none |
| `varde.shutdown-drain-timeout` | `30s` | How long shutdown waits for running handlers before it [interrupts them](tasks.md#shutdowns-and-outages) |
| `varde.health.max-total-queue-size` | unset | Maximum total live tasks (`ready + active + scheduled + suspended`) across all topics before `Varde.health()` reports `DEGRADED` |

## Topics

| Property | Default | Description |
|---|---|---|
| `varde.mode` | `worker` | `producer-only` makes a node that pushes tasks but runs none; see [operations](operations.md#producers-and-worker-pools) |
| `varde.worker.include-topics`, `.exclude-topics` | `[]` | Topic names or `*` patterns this node runs, or doesn't; `exclude-topics` wins. See [operations](operations.md#producers-and-worker-pools) |
| `varde.processing.enabled`, `.include`, `.exclude` | | Deprecated names of the three above; `enabled=false` is `varde.mode=producer-only` |
| `varde.defaults.*` | unset | Defaults for every topic, applied before the handler's `configure(...)` |
| `varde.topics.<name>.*` | unset | Overrides for one topic, applied after it |

Both take `ordering`, `lane-blocking`, `max-concurrency-per-key` (`FAIR` topics only), `concurrency`, `cluster-concurrency`, `aliases` (one topic only), `batch-size`, `batch-deadline`, `execution-timeout`, `poll-interval`, `listening-poll-interval`,
`synchronous-commit`, `start-paused`, `replaceable`, `settings-version`, `retry.*` (`initial-delay`, `max-delay`, `multiplier`,
`jitter`, `max-attempts`, `budget`, `forever`), `retention.*` (`succeeded`, `filtered`, `cancelled`, `expired`,
`discarded`, `dead-letters`), `dead-letter-auto-revive.*` (`enabled`, `after`, `max-revives`, `forever`) and `health.*`
(`enabled`, `max-failure-rate`, `max-idle-time`, `max-queue-size`, `failure-window`, `min-samples`). Set `enabled=false`
on a topic to turn off an inherited default.

A name or pattern that matches no topic fails at startup, as it does for feeds and workflows.

**Log lines of failed attempts.** See [operations](operations.md#log-lines-of-a-failed-attempt).

| Property | Default | Description |
|---|---|---|
| `varde.failure-logs.enabled` | auto | Keep the last lines that a task logged with an attempt that fails. Unset, only with Spring Boot DevTools, since log lines may hold personal data |
| `varde.failure-logs.max-lines` | `50` | How many lines to keep, from 1 to 500 |
| `varde.failure-logs.max-bytes` | `8000` | About how much they may take together, from 1000 to 65536 |
| `varde.failure-logs.mask` | `[]` | Regular expressions for what to mask in the messages, besides passwords and tokens. Write them as a YAML list or as `mask[0]=...`: a comma in a plain value starts the next expression |

What a node logs has no properties of its own. Set the level of its loggers, such as
`logging.level.io.github.khopland.varde.failures=error`; see [operations](operations.md#logging).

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
| `varde.ui.enabled` | auto | Enable the [dashboard](operations.md#dashboard-varde-ui); unset auto-enables when Spring Boot DevTools is on the classpath and disables otherwise |
| `varde.ui.mode` | `auto` | Access mode: `auto` (`dev` with DevTools, `protected` otherwise), `dev` (anonymous local operator), or `protected` (fail-closed; requires auth) |
| `varde.ui.path` | `/varde` | Mount path when embedded in Spring MVC |
| `varde.ui.operator-roles` | empty | Servlet roles (`isUserInRole`) granted operator rights when using the default `Principal` resolver in `protected` mode |
| `varde.ui.standalone` | `false` | Run standalone `VardeUiServer` on `host:port` even in a Spring MVC web app (non-web apps always run standalone) |
| `varde.ui.host`, `varde.ui.port` | `127.0.0.1`, `8085` | Where the standalone server listens |
| `varde.ui.request-timeout` | `30s` | How long one dashboard API request may run before it is given up with 503 |
| `varde.ui.max-concurrent-requests` | `8` | Dashboard API requests served at once; another waits up to 2 s for a slot, then gets 503 |
| `varde.ui.allowed-hosts` | empty | Further hosts the standalone server is [opened at](operations.md#dashboard-varde-ui), such as `varde.example.com`; needed behind a proxy and with the host `0.0.0.0` or `::` |
| `varde.ui.allow-unredacted-repro` | `false` | Allow callers with payload access to export unredacted `.varde-repro.json` bundles via `?redact=none` (register a `ReproRedactor` bean to customize PII scrubbing) |
| `varde.devtools.fast-lifecycle` | `true` | When Spring Boot DevTools is on the classpath, apply shorter unset local defaults (`shutdown-drain-timeout=2s`, `heartbeat-interval=2s`, `node-lease=6s`) so hot reloads never wait on stale leases. While the application is [being debugged](tasks.md#breakpoints), the lease is an hour instead |
| `management.info.varde.enabled` | `true` | Contribute zero-query Varde metadata (`version`, `schema`, `mode`, `running`, `healthy`, `topics`, `modules`) to `/actuator/info` |
| `varde.test.observe-data-source` | `true` | With `@VardeTest`, let [crash tests and chaos](testing.md#crashes) see the statements on the application's `DataSource` beans |
| `varde.recurring.enabled` | `true` | Run `RecurringSchedule` beans and `@VardeScheduled` methods |
| `varde.recurring.prune-unregistered` | `false` | Delete stored schedules that have no bean |
| `varde.feed.enabled` | `true` | Configure `VardeFeeds` |
| `varde.feed.auto-start` | `true` | Start polling with the engine |
| `varde.feed.keeper-interval` | `1m` | How often to look for new partitions, and to delete old deduplication keys, replays and published events |
| `varde.feed.defaults.*`, `varde.feed.feeds.<name>.*` | unset | `page-size`, `poll-interval`, `concurrency`, `poison-policy`, `start-paused`, `dedup-retention`, `dedup-scope`, `health-on-error`, `health-grace-period`, `health-on-pause`, `pause-grace-period`, `max-consecutive-failures`, `retry.*` |
| `varde.opentelemetry.enabled` | `true` | Trace with [`varde-opentelemetry`](operations.md#tracing-with-opentelemetry-varde-opentelemetry) when it and an `OpenTelemetry` bean are there |
| `varde.workflow.enabled` | `true` | Configure `VardeWorkflows` |
| `varde.workflow.run-prune-interval` | `1h` | How often a node looks for expired runs, which it then deletes 1,000 at a time |
| `varde.workflow.defaults.*`, `varde.workflow.workflows.<name>.*` | unset | `concurrency`, `batch-size`, `step-concurrency`, `activation-deadline`, `retention`, `version`, `key-uniqueness`, `key-uniqueness-duration`, `retry.*` |

Each module binds its own properties bean, which you can inject: `VardeProperties` (`varde.*`), `VardeFeedProperties`
(`varde.feed.*`), `VardeWorkflowProperties` (`varde.workflow.*`), `VardeUiProperties` (`varde.ui.*`),
`VardeRecurringProperties` (`varde.recurring.*`), `VardeAdminProperties` (`varde.admin.*`) and
`VardeMetricsProperties` (`varde.metrics.*`). Feed enums such as `poison-policy` and `health-on-error` bind to their
types, so a misspelt value fails at startup and your IDE completes the values.

## Other frameworks

There is a starter for Spring Boot only. Elsewhere, such as in Quarkus, make a `Varde` with `Varde.builder(dataSource)`, call
`start()` when the application starts and `close()` before its connection pool closes. [`examples/plain-java`](../examples/plain-java)
does so without a framework. Varde sees the size and use of a HikariCP or Agroal pool, and opens the connection that listens for
new tasks outside of it. For how busy an Agroal pool is, turn on its metrics (`quarkus.datasource.metrics.enabled=true`).

To let pushes join your framework's transactions, give the builder a `TransactionBinding`. This one is for JTA, which is what
`@Transactional` uses in Quarkus:

```java
record JtaBinding(DataSource pool, TransactionSynchronizationRegistry registry) implements TransactionBinding {
    @Override
    public Optional<ActiveTransaction> current() {
        int status = registry.getTransactionStatus();
        return status == Status.STATUS_ACTIVE || status == Status.STATUS_MARKED_ROLLBACK
            ? Optional.of(new Joined()) : Optional.empty();
    }

    private final class Joined implements ActiveTransaction {
        @Override
        public Optional<Connection> connection() {
            try {
                return Optional.of(pool.getConnection()); // the transaction's own
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void release(Connection connection) {
            try {
                connection.close(); // the pool keeps it open until the transaction ends
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void afterCommit(Runnable action) {
            afterCompletion(committed -> {
                if (committed) {
                    action.run();
                }
            });
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            registry.registerInterposedSynchronization(new Synchronization() {
                @Override
                public void beforeCompletion() {}

                @Override
                public void afterCompletion(int status) {
                    action.accept(status == Status.STATUS_COMMITTED);
                }
            });
        }
    }
}
```

What Varde commits by itself, such as `varde.admin()`, fails inside a JTA transaction, because Agroal gives out only the
connection that is part of it. Call it outside, or in a method with `@Transactional(TxType.NOT_SUPPORTED)`.

## Native images

The Spring Boot starter works in a GraalVM native image, which you build
[as for any Spring Boot application](https://docs.spring.io/spring-boot/reference/packaging/native-image/index.html).
[`examples/shop`](../examples/shop) is built and tried as one every night.

What Varde itself needs is in its jars, for any framework or none. The starter also registers the payloads that it can see
in the types of your beans: those of a `TopicHandler<Order>` and its relatives, a `WorkflowHandler<Order, Receipt>`, a
`FeedHandler` and a `PublishedFeed`, and the topics of `@VardeTask` methods and the types of `@VardeWorkflow` methods,
which it lets Spring call. What only appears inside a method, you register yourself:

```java
@Configuration
@RegisterReflectionForBinding({Packed.class, Receipt.class})
class OrderFlowConfiguration { ... }
```

These are the results of workflow steps, signals, handlers in a `TopicHandlers.of(...)`, and payloads of topics that this
application only pushes to. A `FeedHandler` that is not a bean needs `@RegisterReflection`, or the application doesn't start.

Without Spring, register all of these with your framework, or in
[metadata](https://www.graalvm.org/latest/reference-manual/native-image/metadata/) of your own: payloads, results of steps, the
interfaces that extend `TopicSpec` or `WorkflowSpec`, the methods of a `FeedHandler`, and a proxy for each `PublishedFeed`. In
Quarkus, that is `@RegisterForReflection`, with `methods = true` for a `FeedHandler`, and `@RegisterForProxy`.

## Schema migration

With `varde.migrate-schema=true` Varde creates its schema and tables when it starts: the core's, and those of
`varde-recurring`, `varde-feed`, `varde-workflow` and `varde-resilience` when they are on the class path. Each script runs once, and its
version is recorded in `varde.schema_version`. To do it yourself, set `varde.migrate-schema=false` (or
`Varde.builder(ds).migrateSchema(false)`) and use one of these. Each covers every Varde module on the class path:

- **Flyway:** add `SchemaMigrator.FLYWAY_LOCATION` (`classpath:io/github/khopland/varde/db`) to the locations. Every
  module's scripts are in that location, numbered across modules, so they share one history table:

  ```java
  Flyway.configure().dataSource(ds).locations(SchemaMigrator.FLYWAY_LOCATION).load().migrate();
  ```

  Add a module to a database Flyway has already migrated further, and its script has a lower version than the last one
  applied. Set `outOfOrder(true)` so Flyway applies it.
- **Liquibase:** include `SchemaMigrator.LIQUIBASE_CHANGELOG`
  (`io/github/khopland/varde/db/liquibase/varde-changelog.xml`). It includes one changelog per script from each
  module's jar.
- **Other tools, or another schema name:** run the DDL from `SchemaMigrator.script("orders_q")`, or call
  `SchemaMigrator.migrate(dataSource, "orders_q")`. The bundled scripts name `varde` directly, so Flyway and Liquibase
  only work for the default schema.

Once the tables exist, the engine needs no DDL rights.

### Upgrading

From 0.3.0 on, every release works with the tables of the release before it, and the two can run at the same time. So upgrade
one release at a time, with an ordinary rolling deploy: the first new node migrates the schema while old ones go on.

A node checks the tables when it starts, also with `migrate-schema=false`. It refuses to start if a script has not run yet, or
if a newer version has changed the tables in a way that it can't deal with, and says which. A rollback to the release before
therefore either works or fails at once.

Varde 0.3 itself has a new schema and does not migrate tables of an older version: it refuses to start on them. Let the old
version finish its tasks, then drop the schema (`DROP SCHEMA varde CASCADE`) or give the new version another one with
`varde.schema`.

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
- Everything works behind PgBouncer in transaction mode, except that notifications don't arrive. Set `varde.listen-url`, or
  `Varde.builder(ds).listenUrl(url)`, to the JDBC URL of Postgres itself: each node opens one connection there. Without it, a
  node logs a warning and finds what other nodes push by polling, every `poll-interval`. You need PgBouncer 1.21 or later
  with `max_prepared_statements` set. On older versions, set `prepareThreshold=0`.
- If you set HikariCP's `initializationFailTimeout` to a negative number, so that the application starts without a database, also
  set its `transactionIsolation` to `TRANSACTION_READ_COMMITTED`. HikariCP 7.1 otherwise asks the first connection for the
  level, and if the database goes away just then, the pool gets no connection until the application restarts.
