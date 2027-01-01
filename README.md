# Varde

[![build](https://github.com/khopland/varde/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/khopland/varde/actions/workflows/build.yml)
[![javadoc](https://javadoc.io/badge2/io.github.khopland.varde/varde-core/javadoc.svg)](https://javadoc.io/doc/io.github.khopland.varde/varde-core)

[Documentation](https://khopland.github.io/varde/) · [Javadoc](https://javadoc.io/doc/io.github.khopland.varde/varde-core) · [Admin HTTP API](docs/admin-api.md)

A durable task queue for Java that lives in your Postgres database. Push a task in the same transaction as your
domain write, and a handler runs it on a virtual thread, with retries, ordering, dead letters and an admin UI.

Requires **Java 25**, **Postgres 15+** and, for the optional modules that use them, **Spring Boot 4** and
**Jackson 3**.

- **Transactional.** A push is a plain `INSERT` in your transaction. `task.onCommit(conn -> ...)` commits your writes
  together with the task's completion.
- **Ordered when you need it.** `FIFO` topics run in parallel; `SINGULAR` topics run one task per key at a time, in
  order.
- **No connection held while a handler runs.** Every change to a running task is fenced, so a node that lost its lease
  can't complete work another node took over. [Guarantees](docs/guarantees.md) says exactly what you can rely on.
- **Plain SQL.** The schema is tables and indexes, with no stored procedures, and `varde.task_view` shows every task.
- **More on top.** Pipelines, cron schedules, rate limits and adaptive concurrency are there when you need them.

## Quick start (Spring Boot)

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.khopland.varde</groupId>
      <artifactId>varde-bom</artifactId>
      <version>0.4.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>io.github.khopland.varde</groupId>
    <artifactId>varde-spring-boot-starter</artifactId>
  </dependency>
</dependencies>
```

Or with Gradle:

```kotlin
implementation(platform("io.github.khopland.varde:varde-bom:0.4.0"))
implementation("io.github.khopland.varde:varde-spring-boot-starter")
```

Define a `TopicRef<T>` and a handler:

```java
public final class Topics {
    public static final TopicRef<OrderPlaced> ORDERS = TopicRef.of("orders", OrderPlaced.class);
}

@Component
public class OrdersHandler implements TopicHandler<OrderPlaced> {

    @Override
    public TopicRef<OrderPlaced> topic() {
        return Topics.ORDERS;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR).concurrency(4);
    }

    @Override
    public Decision handle(Task<OrderPlaced> task) {
        // Call other systems here: no database connection is held
        task.onCommit(conn -> markOrderFulfilled(conn, task.payload().orderId()));
        return Decision.success();
    }
}
```

Push to it inside your own transaction:

```java
@Transactional
public void placeOrder(OrderPlaced order) {
    jdbc.update("INSERT INTO orders (id, status) VALUES (?, 'PENDING')", order.orderId());
    varde.push(Topics.ORDERS, order.orderId(), order);
}
```

Varde creates its tables in the `varde` schema on startup. The [quickstart](examples/quickstart) is this application, ready to run
with Docker. Before real work depends on it, go through [the checklist](docs/production.md).

### Without Spring

```java
Varde varde = Varde.builder(dataSource)
    .codecs(new JacksonPayloadCodecs(jsonMapper))
    .topic(Topics.ORDERS, task -> {
        task.onCommit(conn -> markOrderFulfilled(conn, task.payload().orderId()));
        return Decision.success();
    })
    .build();
varde.start();

varde.push(Topics.ORDERS, "order-42", order);
varde.on(connection).push(Topics.ORDERS, "order-42", order); // in your JDBC transaction
```

Varde runs on virtual threads, which don't keep a program alive, so `main` must not return while tasks should run.

### Examples

| Example | What it shows |
|---|---|
| [`quickstart`](examples/quickstart) | The application above, with a database in Docker, the dashboard, a daily schedule and tests |
| [`shop`](examples/shop) | A larger one to run and break: orders that go through several topics, with the dashboard, Prometheus and Grafana |
| [`fair-queue`](examples/fair-queue) | Many customers, of which one orders hundreds of reports and the others don't wait |
| [`import`](examples/import) | A file with 100,000 lines as a batch, and one task when all of them have finished |
| [`plain-java`](examples/plain-java) | A `main` method, JDBC transactions, a task that waits for a payment, and a proper shutdown, without Spring |

## Documentation

| Guide | What it covers |
|---|---|
| [Is Varde for you?](docs/comparison.md) | When to use it, when not, and how it compares |
| Moving from [db-scheduler](docs/from-db-scheduler.md), [JobRunr](docs/from-jobrunr.md) or [Quartz](docs/from-quartz.md) | How the concepts map, code before and after, and running both while the old queue drains |
| [Guarantees](docs/guarantees.md) | Delivery, order, compatibility, and how they are checked |
| [Tasks](docs/tasks.md) | Handlers, pushing, transactions, batches, decisions, retries, ordering, retention |
| [Long tasks, steps and signals](docs/long-tasks.md) | Timeouts, progress, steps that run once, waiting for a signal, shutdowns |
| [Schedules and rate limits](docs/schedules.md) | Recurring schedules (`varde-recurring`) and calls per second (`varde-ratelimit`) |
| [Pipelines and batches](docs/pipelines.md) | Multi-step handlers, one lookup or call per batch |
| [Tidemark](docs/tidemark.md) | Pushing tasks, delivering signals, and appending published events with Tidemark (`varde-tidemark`) |
| [Adaptive concurrency](docs/concurrency.md) | AIMD adaptive concurrency limits and DB pool headroom backpressure (`varde-concurrency`) |
| [Kotlin](docs/kotlin.md) | Reified `TopicRef`/`SignalRef`, `suspend` handlers, and Kotlin DSL builders (`varde-kotlin`) |
| [Extensions](docs/extensions.md) | Writing custom `TopicExtension`s (claim gates, interceptors, observers, claim contexts) |
| [Testing](docs/testing.md) | `VardeExtension`, `@VardeTest` and the movable clock (`varde-junit`) |
| [Configuration](docs/configuration.md) | Spring properties, schema migration, JDBC settings |
| [Before production](docs/production.md) | A checklist: security, shutdown, probes, alerts, the database |
| [Operations](docs/operations.md) | Finding out what is wrong, `VardeAdmin`, producers and worker pools |
| [Dashboard and endpoints](docs/dashboard.md) | The dashboard, who may do what in it, Actuator |
| [Monitoring](docs/monitoring.md) | Logs, health, metrics, traces and alerts |
| [Cost and database maintenance](docs/database.md) | What it costs, retention at high volume, bloat, long transactions, SQL |
| [Admin HTTP API](docs/admin-api.md) | REST endpoints under `/varde/admin`, examples and OpenAPI 3.1 spec |
| [Architecture](docs/architecture.md) | How it works, and deliberate limits |
| [Development](docs/development.md) | Building, testing and CI |
| [Benchmarks](docs/benchmarks.md) | The benchmark harness and its scenarios |

## Modules

| Module | What it is |
|---|---|
| `varde-bom` | Aligns the version of every module |
| `varde-core` | The engine, public API and schema |
| `varde-spring-boot-starter` | Auto-configuration, `@Transactional` pushes, health and `@VardeTest` |
| `varde-junit` | Embedded Postgres, test clock and assertions |
| `varde-micrometer` | Metrics and tracing, with or without Spring |
| `varde-recurring` | Cron and fixed-rate schedules |
| `varde-ratelimit` | Rate limits that all nodes share |
| `varde-concurrency` | Adaptive concurrency limits and DB pool headroom backpressure ([experimental](#experimental-modules)) |
| `varde-pipeline` | Step-by-step batch pipelines on top of `BatchHandler` |
| `varde-tidemark` | Helpers and Spring Boot auto-configuration for using Varde with [Tidemark](https://github.com/khopland/tidemark) |
| `varde-kotlin` | Reified `TopicRef`/`SignalRef`, `suspend` handlers, and Kotlin DSL extensions |
| `varde-ui` | Admin HTTP API and web dashboard |
| `varde-bench` | Benchmark harness (not published) |

### Experimental modules

`varde-concurrency` is experimental. It is tested like the rest and fine to try, but its API, its settings and its behaviour may
change in any release, also after 1.0, until it loses this label. The [changelog](CHANGELOG.md) says what changed. Its types are
marked `@ApiStatus.Experimental`, so IntelliJ IDEA points out where you use them. The task queue itself does not depend on it.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). `mvn install` builds and tests everything. Report security problems as described in
[SECURITY.md](SECURITY.md).

## License

Apache License 2.0, see [LICENSE](LICENSE).
