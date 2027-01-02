# Configuration

Every property has an equivalent on `Varde.Builder`. To reach that builder from Spring, define a `VardeConfigurer` bean. They
run after the properties are applied, in `@Order`.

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
| `varde.headers.propagate` | `[]` | Task headers that go along to follow-up tasks; see [tasks](tasks.md#headers-that-follow-the-work) |
| `varde.headers.mdc.<header>` | unset | MDC key for one of those headers. `tenant-id`, `correlation-id` and `actor-id` have one already |
| `varde.start-new-topics-paused` | `false` | Create new topics paused |
| `varde.heartbeat-interval` | `5s` | How often a node renews its lease |
| `varde.node-lease` | `30s` | How long until other nodes take over a silent node's tasks; at least twice the heartbeat interval |
| `varde.debugging` | auto | Longer defaults for `node-lease` and for the deadlines of handlers, so that a handler can [wait at a breakpoint](long-tasks.md#breakpoints). Unset, they apply if a debugger started the JVM, or with DevTools if one can connect |
| `varde.dedicated-heartbeat-pool` | `true` | Give heartbeats their own two connections. A `producer-only` node has no heartbeat, and gets none |
| `varde.node-retention` | `7d` | How long rows of stopped nodes are kept |
| `varde.batch-retention` | `30d` | How long batches are kept after they completed or were cancelled |
| `varde.admin-history-retention` | `30d` | How long the history of [who did what](operations.md#who-did-what) is kept; `0` writes none |
| `varde.shutdown-drain-timeout` | `30s` | How long shutdown waits for running handlers before it [interrupts them](long-tasks.md#shutdowns-and-outages) |
| `varde.health.max-total-queue-size` | unset | Maximum total live tasks (`ready + active + scheduled + suspended`) across all topics before `Varde.health()` reports `DEGRADED` |

## Topics

| Property | Default | Description |
|---|---|---|
| `varde.mode` | `worker` | `producer-only` makes a node that pushes tasks but runs none; see [operations](operations.md#producers-and-worker-pools) |
| `varde.worker.include-topics`, `.exclude-topics` | `[]` | Topic names or `*` patterns this node runs, or doesn't; `exclude-topics` wins. See [operations](operations.md#producers-and-worker-pools) |
| `varde.defaults.*` | unset | Defaults for every topic, applied before the handler's `configure(...)` |
| `varde.topics.<name>.*` | unset | Overrides for one topic, applied after it |

Both take `ordering`, `lane-blocking`, `max-concurrency-per-key` (`FAIR` topics only), `concurrency`, `batch-size`, `batch-wait`, `batch-deadline`, `execution-timeout`, `poll-interval`, `listening-poll-interval`,
`synchronous-commit`, `start-paused`, `replaceable`, `settings-version`, `retry.*` (`initial-delay`, `max-delay`, `multiplier`,
`jitter`, `max-attempts`, `budget`, `forever`) and `retention.*` (`succeeded`, `filtered`, `cancelled`, `expired`,
`discarded`, `dead-letters`).

[`onDeadLetter`](tasks.md#when-a-task-fails-for-good) has no property, since the topic that it names needs a handler in the code.

A name or pattern that matches no topic fails at startup.

What a node logs has no properties of its own. Set the level of its loggers, such as
`logging.level.io.github.khopland.varde.failures=error`; see [monitoring](monitoring.md#logging).

## Modules

| Property | Default | Description |
|---|---|---|
| `varde.metrics.queue-gauges-enabled` | `true` | Publish queue gauges |
| `varde.metrics.queue-gauges-leader-only` | `true` | One node asks the database for queue and index gauges, and [those of the others are `NaN`](monitoring.md#metrics-and-tracing-varde-micrometer). `false` makes every node ask |
| `varde.metrics.queue-refresh-interval` | `10s` | Base delay between background gauge refreshes |
| `varde.metrics.index-refresh-interval` | `5m` | How often the size and bloat of indexes are read; `0` publishes no gauges for them |
| `varde.metrics.queue-query-timeout` | `5s` | Per-query JDBC timeout for background gauge refreshes; `0` turns it off |
| `varde.admin.enabled` | `false` | Serve the [admin endpoints](dashboard.md#http-endpoints) from your own Spring MVC application |
| `varde.admin.path` | `/varde/admin` | Their base path |
| `varde.admin.query-timeout` | `10s` | Timeout for each query the admin endpoints run, as the dashboard's; `0` turns it off |
| `varde.ui.enabled` | auto | Enable the [dashboard](dashboard.md#dashboard-varde-ui); unset auto-enables when Spring Boot DevTools is on the classpath and disables otherwise |
| `varde.ui.mode` | `auto` | Access mode: `auto` (`dev` with DevTools, `protected` otherwise), `dev` (anonymous local operator), or `protected` (fail-closed; requires auth) |
| `varde.ui.path` | `/varde` | Mount path when embedded in Spring MVC |
| `varde.ui.operator-roles` | empty | Servlet roles (`isUserInRole`) granted operator rights when using the default `Principal` resolver in `protected` mode |
| `varde.ui.standalone` | `false` | Run standalone `VardeUiServer` on `host:port` even in a Spring MVC web app (non-web apps always run standalone) |
| `varde.ui.host`, `varde.ui.port` | `127.0.0.1`, `8085` | Where the standalone server listens |
| `varde.ui.request-timeout` | `30s` | How long one dashboard API request may run before it is given up with 503 |
| `varde.ui.max-concurrent-requests` | `8` | Dashboard API requests served at once; another waits up to 2 s for a slot, then gets 503 |
| `varde.ui.allowed-hosts` | empty | Further hosts the standalone server is [opened at](dashboard.md#dashboard-varde-ui), such as `varde.example.com`; needed behind a proxy and with the host `0.0.0.0` or `::` |
| `varde.devtools.fast-lifecycle` | `true` | When Spring Boot DevTools is on the classpath, apply shorter unset local defaults (`shutdown-drain-timeout=2s`, `heartbeat-interval=2s`, `node-lease=6s`) so hot reloads never wait on stale leases. While the application is [being debugged](long-tasks.md#breakpoints), the lease is five minutes instead |
| `management.info.varde.enabled` | `true` | Contribute zero-query Varde metadata (`version`, `schema`, `mode`, `running`, `healthy`, `topics`, `modules`) to `/actuator/info` |
| `varde.test.observe-data-source` | `true` | With `@VardeTest`, let [crash tests and chaos](testing.md#crashes) see the statements on the application's `DataSource` beans |
| `varde.recurring.enabled` | `true` | Run `RecurringSchedule` beans and `@VardeScheduled` methods (in `varde.mode=producer-only`, the `VardeScheduler` bean stays available for inspection and dynamic registration without starting the polling loop or pruning) |
| `varde.recurring.prune-unregistered` | `false` | Delete stored schedules that have no bean |
| `varde.concurrency.enabled` | `false` | Auto-configure [`AdaptiveConcurrency`](concurrency.md) (`varde-concurrency`). [Experimental](../README.md#experimental-modules), as are the other `varde.concurrency` settings |
| `varde.concurrency.name` | `adaptive-concurrency` | Name shown in logs, metrics, and health diagnostics |
| `varde.concurrency.topics` | `[]` | Topic names to govern (empty: all worker topics on this node) |
| `varde.concurrency.shared` | `false` | Share one adaptive budget across all matching topics on this node |
| `varde.concurrency.min-concurrency` | `1` | Minimum concurrency floor |
| `varde.concurrency.max-concurrency` | topic `concurrency` | Maximum per-node concurrency ceiling |
| `varde.concurrency.initial-concurrency` | `clamp(4, min, max)` | Starting concurrency limit |
| `varde.concurrency.global-max-concurrency` | unset | Optional soft cluster-wide concurrency cap partitioned across live nodes |
| `varde.concurrency.node-refresh-interval` | `5s` | How often live cluster nodes are refreshed when `global-max-concurrency` is set |
| `varde.concurrency.backoff-ratio` | `0.7` | Multiplicative decrease factor on backpressure, in `(0.0, 1.0)` |
| `varde.concurrency.additive-increase` | `1.0` | Additive increase per full window of healthy completions |
| `varde.concurrency.min-utilization-to-grow` | `0.5` | Minimum fraction of current limit in flight required before healthy completions grow the limit (`0.0` disables) |
| `varde.concurrency.backoff-cooldown` | `1s` | Cooldown after a drop preventing repeated drops and premature ramp-up |
| `varde.concurrency.max-backoff-pause` | `5s` | Maximum claim pause applied when honoring `Decision.Retry#retryAfter()` |
| `varde.concurrency.honor-retry-after` | `true` | Pause new claims when a retry carries a positive `retryAfter` delay |
| `varde.concurrency.defer-delay` | `100ms` | Defer delay when all adaptive permits are currently in flight |
| `varde.concurrency.batch-backpressure-threshold` | `0.5` | Minimum fraction of a batch that must fail with backpressure causes to drop concurrency |
| `varde.pool-backpressure.enabled` | `false` | Auto-configure [`PoolBackpressure`](concurrency.md#database-pool-headroom-protection) (`varde-concurrency`). [Experimental](../README.md#experimental-modules), as are the other `varde.pool-backpressure` settings |
| `varde.pool-backpressure.name` | `pool-backpressure` | Name shown in logs, metrics, and health diagnostics |
| `varde.pool-backpressure.include-topics`, `.exclude-topics` | `[]` | Topics to shed under pool pressure, or urgent topics to exclude (mutually exclusive) |
| `varde.pool-backpressure.max-utilization` | `0.75` | Pool `active / max` fraction at or above which shedding activates |
| `varde.pool-backpressure.resume-utilization` | `max-utilization - 0.10` | Pool `active / max` fraction at or below which shedding clears |
| `varde.pool-backpressure.max-wait` | `100ms` | Recent connection wait spike (within Varde's 5 s wait window; min `50ms`) that triggers shedding |
| `varde.pool-backpressure.floor-concurrency` | `0` | In-flight tasks (or batches) allowed per topic while shedding (`0` defers all claims) |
| `varde.pool-backpressure.defer-delay` | `200ms` | Defer delay while shedding |
| `varde.pool-backpressure.max-shed-duration` | `30s` | Maximum continuous shedding before allowing 1 trickle task/batch per topic when no threads await (`0` disables) |
| `varde.pool-backpressure.probe-interval` | unset | Optional background probe interval to wake deferred topics early on recovery |

Each module binds its own properties bean, which you can inject: `VardeProperties` (`varde.*`), `VardeUiProperties`
(`varde.ui.*`), `VardeRecurringProperties` (`varde.recurring.*`), `VardeAdminProperties` (`varde.admin.*`),
`VardeMetricsProperties` (`varde.metrics.*`), `VardeConcurrencyProperties` (`varde.concurrency.*`) and
`VardePoolBackpressureProperties` (`varde.pool-backpressure.*`).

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
        private boolean unknown;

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
                    unknown = status == Status.STATUS_UNKNOWN;
                    action.accept(status == Status.STATUS_COMMITTED);
                }
            });
        }

        @Override
        public boolean isOutcomeUnknown() {
            return unknown; // the connection broke during the commit, so what a task saved must not be written again
        }
    }
}
```

JTA has no savepoints. If your framework has, and a transaction goes back to one, pass `false` at once to the actions of
`afterCompletion` that were registered after it, the last one first, and forget them and those of `afterCommit`. Otherwise
Varde takes for saved what the savepoint undid: a follow-up task may be lost, and a task that `task.complete()` had finished
counts as completed but stays in the queue as running, until its node stops at the latest.

What Varde commits by itself, such as `varde.admin()`, fails inside a JTA transaction, because Agroal gives out only the
connection that is part of it. Call it outside, or in a method with `@Transactional(TxType.NOT_SUPPORTED)`.

## Native images

The Spring Boot starter works in a GraalVM native image, which you build
[as for any Spring Boot application](https://docs.spring.io/spring-boot/reference/packaging/native-image/index.html).
[`examples/shop`](../examples/shop) is built and tried as one every night.

What Varde itself needs is in its jars, for any framework or none. The starter also registers the payloads that it can see
in the types of your beans: those of a `TopicHandler<Order>` and its relatives,
which it lets Spring call. What only appears inside a method, you register yourself:

```java
@Configuration
@RegisterReflectionForBinding({Invoice.class, Receipt.class})
class OrdersConfiguration { ... }
```

These are the results of [steps that run once](long-tasks.md#steps-that-run-once), handlers registered via
`VardeConfigurer`, and payloads of topics that this application only pushes to.

Without Spring, register all of these with your framework, or in
[metadata](https://www.graalvm.org/latest/reference-manual/native-image/metadata/) of your own: payloads and results of steps. In Quarkus, that is `@RegisterForReflection`.

## Schema migration

With `varde.migrate-schema=true` Varde creates its schema and tables when it starts: the core's, and those of
`varde-recurring` and `varde-ratelimit` when they are on the class path. Each script runs once, and its
version is recorded in `varde.schema_version`. A script that has to wait for a table for two seconds (twice the server's
`deadlock_timeout`) steps back and tries again a second later, so that pushes and claims don't queue up behind it. The start fails
if that has not helped for a minute and a half. Of several nodes that start together, one tries and the others wait for it.

To do it yourself, set `varde.migrate-schema=false` (or `Varde.builder(ds).migrateSchema(false)`) and use one of these. Each covers
every Varde module on the class path:

- **Flyway:** for the default `varde` schema, add `SchemaMigrator.FLYWAY_LOCATION`
  (`classpath:io/github/khopland/varde/db`) to the locations. Every module's scripts are in that location, numbered
  across modules, so they share one history table:

  ```java
  Flyway.configure().dataSource(ds).locations(SchemaMigrator.FLYWAY_LOCATION).load().migrate();
  ```

  Add a module to a database Flyway has already migrated further, and its script has a lower version than the last one
  applied. Set `outOfOrder(true)` so Flyway applies it.

  If you leave out a module whose script Flyway has applied, `migrate()` fails, since it looks for that script. Tell Flyway to do
  without it, with `ignoreMigrationPatterns("versioned:missing")`.

  For a custom schema (such as `orders_q`), wrap `SchemaMigrator.scripts("orders_q")` in Flyway's `JavaMigration` so
  each module's script is rendered for the target schema and tracked in Flyway's history table:

  ```java
  JavaMigration[] vardeMigrations = SchemaMigrator.scripts("orders_q").stream()
      .map(s -> new JavaMigration() {
          @Override public MigrationVersion getVersion() { return MigrationVersion.fromVersion(String.valueOf(s.version())); }
          @Override public String getDescription() { return s.description(); }
          @Override public Integer getChecksum() { return s.sql().hashCode(); }
          @Override public boolean canExecuteInTransaction() { return true; }
          @Override public void migrate(Context context) throws Exception {
              try (Statement st = context.getConnection().createStatement()) {
                  st.execute(s.sql());
              }
          }
      })
      .toArray(JavaMigration[]::new);

  Flyway.configure().dataSource(ds).javaMigrations(vardeMigrations).load().migrate();
  ```
- **Liquibase:** include `SchemaMigrator.LIQUIBASE_CHANGELOG`
  (`io/github/khopland/varde/db/liquibase/varde-changelog.xml`). It includes one changelog per script from each
  module's jar. To install into a custom schema, set the `varde.schema` Liquibase property (default `varde`) before
  including the changelog:

  ```xml
  <property name="varde.schema" value="orders_q"/>
  <include file="io/github/khopland/varde/db/liquibase/varde-changelog.xml"/>
  ```

  Or pass it as a changelog parameter (for example, `spring.liquibase.parameters.varde.schema=orders_q` in Spring Boot).
- **Other tools:** run the DDL from `SchemaMigrator.script("orders_q")` or `SchemaMigrator.scripts("orders_q")`, or call
  `SchemaMigrator.migrate(dataSource, "orders_q")`.

Once the tables exist, the engine needs no DDL rights. If your application connects as another user than the one that creates them,
that user needs these, and again when a new release or another Varde module adds tables, before the new nodes start:

```sql
GRANT USAGE ON SCHEMA varde TO app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA varde TO app;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA varde TO app;
```

### Upgrading

From 0.4.0 on, every release works with the tables of the release before it, and the two can run at the same time. So upgrade
one release at a time, with an ordinary rolling deploy: the first new node migrates the schema while old ones go on.

A node checks the tables when it starts, also with `migrate-schema=false`. It refuses to start if a script has not run yet, or
if a newer version has changed the tables in a way that it can't deal with, and says which. A rollback to the release before
therefore either works or fails at once.

**Varde 0.4 does not migrate the tables of an older version**, 0.3 included: it refuses to start on them. To upgrade:

1. Stop what pushes tasks, and let the old version finish those that wait. Dead letters and finished tasks are lost with the schema.
2. Stop the old version. If you read or publish feeds, move their tables to the schema of
   [Tidemark](https://github.com/khopland/tidemark), the library that the feeds are now. It goes on from there, with all positions
   and events.

   ```sql
   CREATE SCHEMA tidemark;
   ALTER TABLE varde.feed SET SCHEMA tidemark;
   ALTER TABLE varde.feed_seen_key SET SCHEMA tidemark;
   ALTER TABLE varde.feed_event SET SCHEMA tidemark;
   ALTER SEQUENCE varde.feed_event_seq SET SCHEMA tidemark;
   ```
3. Drop the old schema: `DROP SCHEMA varde CASCADE`.
4. If Flyway or Liquibase runs Varde's scripts, have it forget them. Flyway also needs `outOfOrder(true)` if you have scripts of
   your own with higher versions.

   ```sql
   DELETE FROM flyway_schema_history WHERE script LIKE 'V00_\_\_varde\_%';
   DELETE FROM databasechangelog WHERE author = 'varde' AND id LIKE 'varde-00%';
   ```
5. Start the new version.

To let both run for a while instead, give the new version another schema with `varde.schema`, and stop the old one once it has no
tasks left. See [schema migration](#schema-migration) for running Flyway or Liquibase against a custom schema.

## Several queues in one database

`varde.schema=orders_q`, or `Varde.builder(ds).schema("orders_q")`, puts every table in that schema. Engines with different
schemas have their own tables, locks and notification channels, and never see each other's tasks. The other modules
follow the engine's schema.

## Several data sources

With more than one `DataSource` bean, annotate Varde's with `@VardeDataSource` or name it in `varde.data-source`.
Otherwise Varde uses the primary one. A push joins your `@Transactional` only if that transaction is on Varde's data
source. With Spring Data JPA and Hibernate on the same `DataSource`, pushes inside `@Transactional` join that transaction
automatically; see [Spring Data JPA and Hibernate](tasks.md#spring-data-jpa-and-hibernate) for how to write from handlers.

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
