# Varde

[![build](https://github.com/khopland/varde/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/khopland/varde/actions/workflows/build.yml)

A durable task queue for Java that lives in your Postgres database. Push a task in the same transaction as your
domain write, and a handler runs it on a virtual thread, with retries, ordering, dead letters and an admin UI.

Requires **Java 25**, **Postgres 15+** and, for the optional modules that use them, **Spring Boot 4** or **Quarkus 4**, and
**Jackson 3**.

- **Transactional.** A push is a plain `INSERT` in your transaction. `task.onCommit(conn -> ...)` commits your writes
  together with the task's completion.
- **Ordered when you need it.** `FIFO` topics run in parallel; `SINGULAR` topics run one task per key at a time, in
  order.
- **No connection held while a handler runs.** Every change to a running task is fenced, so a node that lost its lease
  can't complete work another node took over. [Guarantees](docs/guarantees.md) says exactly what you can rely on.
- **Plain SQL.** The schema is tables and indexes, with no stored procedures, and `varde.task_view` shows every task.
- **More on top.** Pipelines, durable workflows, feeds, cron schedules and rate limits are there
  when you need them.

## Quick start (Spring Boot)

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.khopland.varde</groupId>
      <artifactId>varde-bom</artifactId>
      <version>0.3.0</version>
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

Define a handler. Its class is the topic:

```java
@Component
@VardeName("orders")
public class OrdersHandler implements TopicHandler<OrderPlaced> {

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
    varde.push(OrdersHandler.class, order.orderId(), order);
}
```

Varde creates its tables in the `varde` schema on startup.

### Quarkus

[`varde-quarkus`](docs/quarkus.md) is an extension that does the same with CDI beans, JTA transactions and `application.properties`:

```java
static final TopicRef<OrderPlaced> ORDERS = TopicRef.of("orders", OrderPlaced.class);

@Transactional
public void placeOrder(OrderPlaced order) {
    store(order);
    varde.push(ORDERS, order.orderId(), order);
}

@VardeTask(name = "orders", concurrency = 4)
void fulfil(OrderPlaced order, Task<OrderPlaced> task) {
    task.onCommit(conn -> markOrderFulfilled(conn, order.orderId()));
}
```

### Without a framework

```java
Varde varde = Varde.builder(dataSource)
    .codecs(new JacksonPayloadCodecs(jsonMapper))
    .handler(new OrdersHandler())
    .build();
varde.start();

varde.push(OrdersHandler.class, "order-42", order);
varde.on(connection).push(TaskDraft.of(OrdersHandler.class, "order-42", order)); // in your JDBC transaction
```

Varde runs on virtual threads, which don't keep a program alive, so `main` must not return while tasks should run.

### Examples

| Example | What it shows |
|---|---|
| [`quickstart`](examples/quickstart) | The application above, with tests |
| [`shop`](examples/shop) | A larger one to run and break: orders as workflows, with the dashboard, Prometheus and Grafana |
| [`fair-queue`](examples/fair-queue) | Many customers, of which one orders hundreds of reports and the others don't wait |
| [`import`](examples/import) | A file with 100,000 lines as a batch, and one task when all of them have finished |
| [`quarkus`](examples/quarkus) | A Quarkus application with a task, a workflow, a schedule and the dashboard, on the JVM or as a native image |
| [`plain-java`](examples/plain-java) | A `main` method, JDBC transactions and a proper shutdown, without Spring |

## Documentation

| Guide | What it covers |
|---|---|
| [Is Varde for you?](docs/comparison.md) | When to use it, when not, and how it compares |
| Moving from [db-scheduler](docs/from-db-scheduler.md), [JobRunr](docs/from-jobrunr.md) or [Quartz](docs/from-quartz.md) | How the concepts map, code before and after, and running both while the old queue drains |
| [Guarantees](docs/guarantees.md) | Delivery, order, compatibility, and how they are checked |
| [Tasks](docs/tasks.md) | Handlers, pushing, decisions, retries, ordering, retention, schedules, rate limits |
| [Pipelines and batches](docs/pipelines.md) | Multi-step handlers, one lookup or call per batch |
| [Workflows](docs/workflows.md) | Durable multi-step runs with timers and signals, written as plain Java methods (`varde-workflow`); [`examples/shop`](examples/shop) uses one |
| [Compile-time linter & schema lockfile](docs/compiler.md) | `javac` annotation processor catching workflow replay bugs, annotation mistakes, and breaking payload changes (`varde-compiler`) |
| [Feeds](docs/feeds.md) | Reading Atom, HTTP, Kafka, RabbitMQ, SQS or SQL streams, and publishing your own (`varde-feed`) |
| [Extensions](docs/extensions.md) | Writing custom `TopicExtension`s (claim gates, interceptors, observers, batch contexts) |
| [Quarkus](docs/quarkus.md) | The extension: beans, transactions, configuration, the dashboard, tests and native images (`varde-quarkus`) |
| [Kotlin](docs/kotlin.md) | Reified pushes, builders for handlers, pipelines and workflows, and `suspend` handlers (`varde-kotlin`) |
| [Testing](docs/testing.md) | `VardeExtension`, `@VardeTest` and the movable clock (`varde-junit`) |
| [Configuration](docs/configuration.md) | Spring properties, schema migration, JDBC settings |
| [Operations](docs/operations.md) | `VardeAdmin`, the dashboard, metrics and health |
| [Architecture](docs/architecture.md) | How it works, and deliberate limits |
| [Development](docs/development.md) | Building, testing and CI |
| [Benchmarks](docs/benchmarks.md) | The benchmark harness and its scenarios |

## Modules

| Module | What it is |
|---|---|
| `varde-bom` | Aligns the version of every module |
| `varde-core` | The engine, public API and schema |
| `varde-spring-boot-starter` | Auto-configuration, `@Transactional` pushes, health and `@VardeTest` |
| `varde-quarkus`, `varde-quarkus-junit` | Quarkus extension, and `@VardeTest` for its tests ([experimental](#experimental-modules)) |
| `varde-junit` | Embedded Postgres, test clock and assertions |
| `varde-micrometer` | Metrics and tracing, with or without Spring |
| `varde-opentelemetry` | Tracing with nothing but `opentelemetry-api` ([experimental](#experimental-modules)) |
| `varde-kotlin` | Reified pushes, builders and `suspend` handlers for Kotlin ([experimental](#experimental-modules)) |
| `varde-workflow` | Durable workflows ([experimental](#experimental-modules)) |
| `varde-compiler` | Compile-time workflow/task linter, schema lockfile checker, and opt-in typed client generator ([experimental](#experimental-modules)) |
| `varde-feed` | Durable feed reading and publishing, with SQL sources built in ([experimental](#experimental-modules)) |
| `varde-feed-web`, `-kafka`, `-rabbitmq`, `-sqs` | Feed sources, plus a Kafka sink and Atom and JSON Feed output; `varde-feed-test` has in-memory sources and test kits ([experimental](#experimental-modules)) |
| `varde-recurring` | Cron and fixed-rate schedules |
| `varde-resilience` | `RateLimit`, `CircuitBreaker`, `AdaptiveConcurrency`, `PrioritizingTaskLimiter` and `DeadLetterGuard` |
| `varde-ui` | Admin HTTP API and web dashboard |
| `varde-bench` | Benchmark harness (not published) |

### Experimental modules

`varde-workflow`, `varde-compiler`, the `varde-feed` modules, `varde-opentelemetry`, `varde-kotlin` and the
`varde-quarkus` modules are experimental. They are tested like the rest and fine to try, but their API and behaviour may
change in any release, also after 1.0, until they lose this label. The [changelog](CHANGELOG.md) says what changed.
Their types are marked `@ApiStatus.Experimental`, so IntelliJ IDEA points out where you use them. The task queue itself
does not depend on them.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). `mvn install` builds and tests everything. Report security problems as described in
[SECURITY.md](SECURITY.md).

## License

Apache License 2.0, see [LICENSE](LICENSE).
