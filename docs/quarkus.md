# Quarkus (`varde-quarkus`)

> **Experimental.** The API and the properties of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules).

`varde-quarkus` is a Quarkus 4 extension. It makes Varde from your CDI beans and `application.properties`, lets a push join
your `@Transactional`, and works in a native image. The other guides hold here too: where they show a Spring bean, declare a CDI
bean, and where they name a property `varde.*`, write `quarkus.varde.*`.

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-quarkus</artifactId>
</dependency>
```

With `varde-bom` in `dependencyManagement`, after Quarkus' own BOM, it needs no version.

```properties
quarkus.datasource.db-kind=postgresql
```

Dev mode then starts a Postgres in Docker by itself, and Varde makes its tables when the application starts.
[`examples/quarkus`](../examples/quarkus) is a whole application, with tests.

## Handlers and pushing

```java
@ApplicationScoped
public class Orders {

    @VardeName("order-placed")
    public interface OrderPlaced extends TopicSpec<Order> {}

    @Inject Varde varde;

    @Transactional
    public void place(Order order) {
        store(order);
        varde.push(OrderPlaced.class, order.id(), order); // rolls back with the rest
    }

    @VardeTask(OrderPlaced.class)
    void fulfil(Order order, Task<Order> task) {
        // Call other systems here: no database connection is held
        task.onCommit(connection -> markFulfilled(connection, order));
    }
}
```

- **`@VardeTask`** makes a method the handler of a topic. It takes the payload, the `Task`, both or neither, and returns nothing
  or a `Decision`. `@VardeTask(name = "welcome-email", ordering = Ordering.SINGULAR, maxAttempts = 5)` needs no interface.
- **Handler beans** work as [everywhere](tasks.md#handlers): a bean that is a `TopicHandler`, `KeyTopicHandler`,
  `BatchTopicHandler` or `PipelineHandler` is found, and so are those that a producer method makes with `forTopic`.
- **`@VardeScheduled(cron = "0 7 * * 1-5", zone = "Europe/Oslo")`** runs a method on a schedule, once in the whole cluster. It
  needs `varde-recurring`. Beans of type `RecurringSchedule` work too.
- **`@VardeWorkflow`** makes a method a [workflow](workflows.md), with `varde-workflow`. `VardeWorkflows` can be injected.
- **Feeds** come with `varde-feed`: `FeedHandler` beans are read, `FeedPublication` beans are published, and a `PublishedFeed`
  interface can be injected to append events. See [below](#serving-published-feeds) for how to serve them.

The annotations are in `io.github.khopland.varde.quarkus`. A method with one must not be private or static, and its class
becomes a singleton if it has no scope. Mistakes, such as a parameter that can't be given, a topic
without a name or a schedule with both a cron expression and a rate, **fail the build**, all of them at once.

Each run of a handler is on a virtual thread, and has a CDI request context of its own. So `@RequestScoped` beans and an
injected `EntityManager` work in it.

> A handler with `@Transactional` holds a connection for as long as it runs. That is fine for one that only uses the database.
> For others, write in `task.onCommit(...)`.

### Producers

Give producer methods for Varde's types `@Singleton`, not `@ApplicationScoped`. Several of these types are records, which
CDI can't make a client proxy for:

```java
@Produces @Singleton
TopicHandlers mails() { return TopicHandlers.of(new WelcomeMail(), new Reminder()); }
```

These beans are also used if you declare them: `PayloadCodecs`, `PayloadUpcasters`, `VardeObserver`, `TopicExtension`,
`BatchContextRegistration`, `RetentionPurgeCallback` and `ReproRedactor`. For what has no property, declare a `VardeConfigurer`,
`VardeWorkflowConfigurer` or `VardeFeedConfigurer`, which get the builder. A `Varde` bean of your own replaces the extension's.

Payloads are written with the `JsonMapper` of `quarkus-jackson`, so a `JsonMapperBuilderCustomizer` applies to them too.
Before you change it, think of the tasks that are already stored.

### Hibernate ORM

`VardeCommitHooks.entityManager` runs Hibernate on Varde's connection as the task commits:

```java
task.onCommit(VardeCommitHooks.entityManager(sessionFactory, em -> em.persist(new Receipt(charge))));
```

For jOOQ, use `DSL.using(connection, SQLDialect.POSTGRES)` in the hook.

## Configuration

`quarkus.varde.*` has the properties of [the Spring starter](configuration.md), with the same names and defaults, other than:

| Property | Default | Description |
|---|---|---|
| `quarkus.varde.enabled` | `true` | Build the application with Varde. Fixed at build time |
| `quarkus.varde.data-source` | unset | Name of the [Quarkus data source](https://quarkus.io/guides/datasource) with Varde's tables, if not the default one. Fixed at build time |
| `quarkus.varde.workflow.enabled`, `.feed.enabled`, `.recurring.enabled`, `.opentelemetry.enabled` | `true` | Use that module if it is a dependency. Fixed at build time |
| `quarkus.varde.metrics.enabled`, `.health.enabled` | `true` | Have [metrics and health checks](#health-metrics-and-traces). Fixed at build time |
| `quarkus.varde.ui.enabled` | in dev mode only | Serve the [dashboard](#dashboard). Fixed at build time |
| `quarkus.varde.ui.path` | `/varde` | Where it is, below `quarkus.http.root-path`. Fixed at build time |
| `quarkus.varde.admin.enabled`, `.path` | `false`, `/varde/admin` | Serve the [admin endpoints](#admin-endpoints). Fixed at build time |
| `quarkus.varde.failure-logs.enabled` | in dev mode only | Keep the [log lines of failed attempts](operations.md#log-lines-of-a-failed-attempt) |
| `quarkus.varde.dev.fast-lifecycle` | `true` | In dev mode, use shorter defaults (`shutdown-drain-timeout=2s`, `heartbeat-interval=2s`, `node-lease=6s`), so that a reload doesn't wait for old leases |

A topic or schedule with a dot in its name goes in quotes: `quarkus.varde.topics."scheduled.daily-report".max-attempts=3`. The
deprecated `varde.processing.*` have no counterpart. A name or pattern that matches no topic fails at startup.

If you change an option that Varde [stores](tasks.md#options), such as `maxAttempts`, raise `settingsVersion` with it, also
in dev mode. A reload is refused otherwise.

Varde takes its connections from the Agroal pool that Quarkus makes, and needs a data source with JTA transactions, which is
the default. With `quarkus.datasource.jdbc.transactions=disabled`, a push in a `@Transactional` method fails, as it could
not join. [`migrate-schema=false`](configuration.md#schema-migration) leaves the tables to you, such as with
`quarkus-flyway` and `quarkus.flyway.locations=db/migration,io/github/khopland/varde/db`.

## Dashboard

With `varde-ui`, dev mode has the [dashboard](operations.md#dashboard-varde-ui) at `/varde`, open to you, with a link in the
Dev UI. Elsewhere, set `quarkus.varde.ui.enabled=true` when you build. It is then in `protected` mode: the application
refuses to start unless there is a way to sign in, which is a Quarkus security extension such as `quarkus-oidc`, or a
`VardeUiUserResolver` bean.

```properties
quarkus.varde.ui.enabled=true
# These may change things. Others who are signed in may look, but don't see payloads
quarkus.varde.ui.operator-roles=varde-admin
# Those who are not signed in are asked to
quarkus.http.auth.permission.varde.paths=/varde/*
quarkus.http.auth.permission.varde.policy=authenticated
```

Or decide for yourself:

```java
@ApplicationScoped
public class DashboardUsers implements VardeUiUserResolver {
    @Override
    public UiUser resolve(SecurityIdentity identity, RoutingContext request) {
        if (identity.isAnonymous()) return null; // 403
        String name = identity.getPrincipal().getName();
        return identity.hasRole("varde-admin") ? UiUser.operator(name) : UiUser.viewer(name);
    }
}
```

An application without HTTP, or with `quarkus.varde.ui.standalone=true`, has the dashboard on a server of its own at
`127.0.0.1:8085`, which a `VardeUiConfigurer` bean can configure further.

## Admin endpoints

`quarkus.varde.admin.enabled=true` serves the [admin endpoints](operations.md#http-endpoints) at `/varde/admin`, with those of
feeds and workflows below it. They need `quarkus-rest-jackson`, and are below `quarkus.rest.path` if you set that. They have no
security of their own, so cover the path:

```properties
quarkus.http.auth.permission.varde-admin.paths=/varde/admin/*
quarkus.http.auth.permission.varde-admin.policy=authenticated
```

They answer as those of the Spring starter do, but the rate limits have no `ETag`: use `expectedRevision`. Durations and
dates are written as `quarkus.jackson.*` says, so by default a duration is a number of seconds.

## Serving published feeds

A [published feed](feeds.md) with `serve(...)` is reachable once you mount it, since only you know who may read it:

```java
void routes(@Observes Router router, VardeFeeds feeds) {
    PublishedFeedRoutes.mount(router, feeds);
}
```

`PublishedFeedResponses` does the same from a REST resource of yours.

## Health, metrics and traces

| With | You get |
|---|---|
| `quarkus-smallrye-health` | [Readiness checks](operations.md#health) `Varde`, and one each for workflows and feeds, at `/q/health/ready` |
| `varde-micrometer` and a Micrometer registry of Quarkus | The [metrics](operations.md#metrics-and-tracing-varde-micrometer) |
| `varde-opentelemetry` and `quarkus-opentelemetry` | [Traces](operations.md#tracing-with-opentelemetry-varde-opentelemetry) from the push to the handler, on Quarkus' own `OpenTelemetry` |

They are readiness checks and not liveness checks, because a restart doesn't help a node that has lost its database.

## Testing

Add `varde-quarkus-junit` in `test` scope, and put `@VardeTest` next to `@QuarkusTest`:

```java
@QuarkusTest
@VardeTest(processing = VardeTest.Processing.MANUAL)
class OrdersTest {
    @Inject Orders orders;
    @Inject VardeTester varde;

    @Test
    void aPlacedOrderIsFulfilled() {
        orders.place(new Order("o-1"));
        varde.drain(Orders.OrderPlaced.class); // runs until nothing is left to run
        varde.assertSucceeded(Orders.OrderPlaced.class, "o-1");
    }
}
```

- **An embedded Postgres** is used if the default data source has no URL, which includes that no Dev Services have started one. It
  needs no Docker. Set `%test.quarkus.datasource.devservices.enabled=false` to always have it, or `embeddedPostgres = false` to never.
- **`processing = MANUAL`** runs tasks only when the test says so. By default they run in the background, as in production.
- **After each test**, Varde is reset: tasks, workflow runs, feed positions, paused topics and the clock, but not your own
  tables. `resetAfterEach = false` turns that off.
- **`WorkflowTester`** can be injected too, with `varde-workflow`.
- **[Crash tests](testing.md#crashes) and [chaos](testing.md#chaos)** see what your handlers do on the default data source.
  `varde.test.observe-data-source=false` turns that off.

Everything else is as in [testing](testing.md#vardetester).

## Native images

`quarkus build --native` works without further configuration, with GraalVM or Mandrel for Java 25. The extension registers
the payloads that it can see: those of handlers, `TopicSpec`, `WorkflowSpec` and `PublishedFeed` types and annotated
methods. What only appears inside a method, such as signals and the results of workflow steps, needs an annotation:

```java
@RegisterForReflection
public record Approval(String by) {}
```

## Compared to the Spring starter

There is no counterpart to the Actuator endpoint `/actuator/varde` and `/actuator/info`, to `RestClientTransport` for feeds
(the default uses the JDK's `HttpClient`), nor to Micrometer's Observation API (use `varde-opentelemetry`).
