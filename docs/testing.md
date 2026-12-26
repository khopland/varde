# Testing (`varde-junit`)

Add `varde-junit` in `test` scope. Tests run against a real embedded Postgres 17, so they need no Docker. Each test
database is cloned from a migrated template in milliseconds.

To test on the version that you run in production, 15 or later, import its binaries:

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.zonky.test.postgres</groupId>
      <artifactId>embedded-postgres-binaries-bom</artifactId>
      <version>16.16.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

## JUnit

`VardeExtension` starts an engine on a fresh database for every test method:

```java
@RegisterExtension
final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new OrdersHandler()));

@Test
void fulfils() {
    ext.varde().push(OrdersHandler.class, "order-42", order);
    ext.tester().drain(OrdersHandler.class);
    ext.tester().assertSucceeded(OrdersHandler.class, "order-42");
}
```

`VardeExtension.withDataSource(...)` uses a database of your own. Tests keep succeeded outcomes for 7 days, unlike
production, so `assertSucceeded` works unless the topic sets its own [retention](tasks.md#retention).

## Spring Boot

Put `@VardeTest` next to `@SpringBootTest`. It needs no other configuration:

```java
@SpringBootTest
@VardeTest
class OrderFlowTest {

    @Autowired OrderService orders;
    @Autowired VardeTester varde;

    @Test
    void committedOrderIsFulfilled() {
        orders.placeOrder("ord-42");
        varde.assertPushed(OrderFulfillmentHandler.class, 1);
        varde.drain(OrderFulfillmentHandler.class); // runs until nothing is left to run
    }

    @Test
    void hourlyDigestFires() {
        varde.advanceClock(Duration.ofHours(1)); // also fires recurring schedules that came due
        varde.drain(OrderDigestHandler.class);
    }
}
```

- **Embedded Postgres** is used when the test has no `DataSource`, `@ServiceConnection` or `spring.datasource.url`. Turn
  it off with `embeddedPostgres = false`.
- **Faster defaults** apply (`varde.heartbeat-interval=200ms`, `varde.node-lease=2s`). They override `application.yml`,
  and test properties override them. In a [debugger](#breakpoints), the lease is an hour.
- **Reset after each test** clears tasks, dead letters, outcomes, captured pushes and the clock, and resumes paused
  topics, so tests share one Spring context. It also deletes workflow runs, feed positions and history (feeds then
  start again from their configured state). It does not touch your own tables. Turn it
  off with `resetAfterEach = false`.
- **`WorkflowTester`** is a bean when `varde-workflow` is on the classpath.

[`QuickstartTest`](../examples/quickstart/src/test/java/com/example/quickstart/QuickstartTest.java) shows the whole setup.

## `VardeTester`

| Method | What it does |
|---|---|
| `drain` | Runs a topic until nothing is left, skipping delays and backoffs in simulated time |
| `drainOnly`, `claimOnly` | Let only one topic run, to check one hop at a time |
| `step` | Runs one batch of a topic's ready tasks |
| `failNext` | Makes a topic's next tasks fail |
| `deliverTwice` | Crashes each task just before its first commit and delivers it again, to check idempotency |
| `assertIdempotent`, `runWithSimulatedCrashBeforeCommit` | Does that for one task, and [checks its effects](#idempotency) |
| `assertPushed`, `assertNothingPushed`, `pushed` | Check what was pushed |
| `assertSucceeded`, `assertDeadLettered`, `assertFiltered`, `assertSuspended`, `assertNoDeadLetters` | Check how tasks ended |
| `advanceClock` | Moves the database clock, without fencing the node |
| `close` | Stops capturing the engines' pushes and removes its `failNext` failures; `VardeExtension` and `@VardeTest` close theirs |

A tester you make yourself with `VardeTester.of(varde)` hooks into the engine until you close it, so close it (or use
try-with-resources) when you make several on one long-lived engine.

## Fluent AssertJ assertions

When `org.assertj:assertj-core` is on the test classpath (included by `spring-boot-starter-test`),
`VardeAssertions.assertThat(...)` provides fluent assertions over `Varde`, `VardeTester`, `VardeExtension`, `Topic`,
`VardeAdmin.TaskSummary`, `BatchInfo`, `BatchSummary`, `TestTask`, and `Decision`:

```java
import static io.github.khopland.varde.junit.VardeAssertions.assertThat;

assertThat(ext)
    .topic(OrdersHandler.class)
        .wasPushed(2)
        .task("order-42")
            .succeeded()
            .andPushed(ShipmentsHandler.class, "order-42")
            .lineage().allSucceeded()
        .and()
    .hasNoDeadLetters();
```

On failure, assertions automatically append a concise snapshot of queue depths, attempt errors, task explanations,
lineage, and captured pushes so you don't have to inspect the database manually.

For pure unit tests without Postgres, `assertThat(testTask)` and `assertThat(decision)` assert on staged pushes,
commit hooks, cursors, progress, and all `Decision` variants:

```java
var task = TestTask.of(OrdersHandler.class, "order-42", order);
assertThat(handler.handle(task)).isSuccess();
assertThat(task)
    .stagedPush(ShipmentsHandler.class, "order-42", expectedShipment)
    .registeredCommitHooks(1);
```

## Breakpoints

You can stop at a [breakpoint](tasks.md#breakpoints) in a handler without losing the task, when your IDE runs the test in debug
mode. The time still counts against the timeout of a `drain`, so give it a longer one if the pause makes the test fail.

## Idempotency

Varde runs a task at least once: a node that dies after the handler and before the commit leaves the task to run again.
`assertIdempotent` pushes a task, crashes it just before its first commit, and delivers it again. The handler runs twice
with the same `task.idempotencyKey()`, while only the second run's commit, `onCommit` hooks and pushes take effect. Then it
runs your check:

```java
tester.assertIdempotent(ChargeHandler.class, "order-42", charge,
    () -> assertThat(payments.chargesFor("order-42")).hasSize(1));
```

It fails if the check fails, if the task doesn't succeed, or if the push was deduplicated, so push an identifier that is
new. `runWithSimulatedCrashBeforeCommit` does the same without the check. What the handler writes in `onCommit` happens
once by itself; a call to another system needs the idempotency key.

## Manual processing

By default workers claim tasks in the background, as in production. A check like "this downstream task is still queued"
then races them: it passes on a fast laptop and fails in CI. With manual processing, tasks only run while you drain:

```java
VardeExtension.create().manualProcessing().configure(...);

@VardeTest(processing = VardeTest.Processing.MANUAL)
```

```java
varde.push(OrdersHandler.class, "o-1", order);
assertThat(admin.topic(OrdersHandler.class).stats().ready()).isEqualTo(1);    // nothing can have claimed it
tester.drain(OrdersHandler.class);                                    // runs this topic only
assertThat(admin.topic(ShipmentsHandler.class).stats().ready()).isEqualTo(1); // the follow-up is still queued
```

Keep the default for tests of background behaviour itself, such as wake-ups between nodes, and wait for an outcome there
rather than sleeping. Recurring schedules also fire on real time, so give them intervals of minutes and use
`advanceClock`.

## Without a database

- `TestTask.of(identifier, payload)` is a `Task` for calling a handler directly. It records staged pushes and commit
  hooks. Use `TestTask.encoded(codec, identifier, payload)` (or `TestTask.encoded(Handler.class, codecs, identifier, payload)`)
  to round-trip the payload through its codec first and catch serialization bugs without a database.
- `TestTask.upcasted(Handler.class, codecs, upcasters, 1, identifier, oldPayload)` is a task that an old release pushed, read
  through your [upcasters](tasks.md#changing-a-payload-type). `TestTask.decoded(...)` takes stored bytes and their content type.
- `TestTask` also has `withHeader(...)`, and `withOnce(step, result)` and `onceResults()` for
  [steps that run once](tasks.md#steps-that-run-once).
- `Pipeline.of(handler).handle(tasks)` runs a [pipeline](pipelines.md).
- `ExtensionHarness` runs a `TopicExtension` as the engine would, on a clock you move.

Workflows have [`WorkflowTester`](workflows.md#testing), and custom feed sources have test kits in `varde-feed-test`.

## Production Repro Replay

Export a redacted, human-diffable `.varde-repro.json` bundle from production using `VardeAdmin.exportRepro(taskId)`,
`WorkflowAdmin.exportRepro(runId)`, or the **Export repro** button in the dashboard (`varde-ui`). By default,
`ReproRedactor.defaults()` scrubs sensitive headers and JSON PII fields while preserving JSON types so records still
deserialize cleanly (use `ReproRedactor.builder().pseudonymize(salt)` when cross-step identifier equality matters).

What [steps that run once](tasks.md#steps-that-run-once) gave is left out of a bundle, so a replayed task runs them again. If the
topic has [upcasters](tasks.md#changing-a-payload-type), replay with `.codecs(upcasters.applyTo(codecs))`.

Drop the exported file into `src/test/resources/repro/` and step directly into the production failure in your IDE with a
frozen clock and zero external calls:

```java
// Task replay (zero-DB on the JUnit thread, or full Postgres with .on(tester))
ReproBundle bundle = ReproBundle.fromResource("repro/orders-4711.varde-repro.json");
var outcome = VardeRepro.replay(bundle)
    .codecs(codecs)
    .handle(Order.class, new OrdersHandler(repo));

// Workflow replay (earlier steps return journaled outputs; execution starts at the failure)
ReproBundle wfBundle = ReproBundle.fromResource("repro/order-flow-order-42.varde-repro.json");
var result = WorkflowRepro.of(new OrderFlow(mockCustomers, realPayments, mockOrders), codecs)
    .fromFailure()
    .overrideStep("load", patchedCustomer) // optional
    .stopAfter("charge")                   // optional: halt before downstream steps
    .replay(wfBundle);
```

`VardeTestClock.setTo(Instant)` and `VardeTester.setClock(Instant)` also let Postgres-backed tests jump directly to
`bundle.dbClock()`.
