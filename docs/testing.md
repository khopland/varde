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
- **[Crash tests](#crashes) and [chaos](#chaos)** see the statements on your own `DataSource` beans too, through a proxy that keeps
  their class. `varde.test.observe-data-source=false` turns that off.

[`QuickstartTest`](../examples/quickstart/src/test/java/com/example/quickstart/QuickstartTest.java) shows the whole setup.

## Quarkus

`varde-quarkus-junit` has a `@VardeTest` to put next to `@QuarkusTest`; see [Quarkus](quarkus.md#testing).

## `VardeTester`

| Method | What it does |
|---|---|
| `drain` | Runs a topic until nothing is left, skipping delays and backoffs in simulated time |
| `drainOnly`, `claimOnly` | Let only one topic run, to check one hop at a time |
| `step` | Runs one batch of a topic's ready tasks |
| `failNext` | Makes a topic's next tasks fail |
| `deliverTwice` | Crashes each task just before its first commit and delivers it again, to check idempotency |
| `assertIdempotent`, `runWithSimulatedCrashBeforeCommit` | Does that for one task, and checks its effects |
| `assertSurvivesEveryCrash`, `crashTest` | Crash a task at [every place where its node could die](#crashes) |
| `withChaos` | Runs a part of a test with [random duplicates, delays and errors](#chaos) |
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

## Crashes

Varde runs a task at least once: a node that dies in the middle of a task leaves it to run again. What your handler had done by
then depends on where the node died. `assertSurvivesEveryCrash` finds the places where it can die, and runs the task once for
each of them:

```java
tester.assertSurvivesEveryCrash(
    run -> TaskDraft.of(ChargeHandler.class, "order-" + run, new Charge("order-" + run, 100)),
    run -> assertThat(payments.chargesFor("order-" + run)).hasSize(1));
```

It pushes the first task and lets it run without a crash, to learn the places. Then it pushes one task for each place, crashes it
there, lets Varde run it again, and does your check. `run` is another number each time, so make the identifier and the data from
it. Each task must also end as the first one did. A failure names the places:

```
The task does not survive 1 of 5 crashes (5 points):

  point 4, after a commit, at ChargeHandler.handle(ChargeHandler.java:31) (attempt 1 of task 'order-5' on 'charge')
    Expected size: 1 but was: 2

To repeat one of them alone, use crashTest().only(4)
```

The places are:

- before and after each JDBC statement of the handler and its `onCommit` hooks, and each commit that the handler does itself
- before and after `task.saveCursor(...)` and `task.once(...)` save
- before the commit of the task
- before and after each call that you mark

**Calls to other systems** can't be seen by themselves, so mark them in the fakes that you give your handlers:

```java
var gateway = CrashPoints.wrap(PaymentGateway.class, new FakeGateway()); // each method of an interface
CrashPoints.call("charge", () -> fake.charge(order));                    // or one call
CrashPoints.mark("file written");                                        // or one place
```

`tester.crashTest()` has more settings. `only(4)` repeats one place, and `maxPoints` says how many are tried: 50, unless you set
it, spread evenly if there are more. The report that a test returns has the ones left out in `skipped()`.
`assertScenario(...)` does the same for work that takes several tasks. Workflows have
[tests of their own](workflows.md#testing).

What a crash is here: an error is thrown at that place, and all that the attempt does after it on the database, or in a call that
you marked, is refused. Its open transactions roll back. Two things differ from a node that really dies: `catch` and `finally`
blocks still run, and the other tasks on the node go on. The kit sees threads that the handler starts only if they use
[`TopicScope.capture()`](tasks.md#several-threads-in-one-handler).

Embedded databases and the `DataSource` beans of a `@VardeTest` are seen by themselves. If you give an extension or an engine a
`DataSource` of your own, wrap it with `CrashPoints.observe(dataSource)` first, and give your handlers the same one.

`assertIdempotent` is a quicker test of one place, just before the first commit:

```java
tester.assertIdempotent(ChargeHandler.class, "order-42", charge,
    () -> assertThat(payments.chargesFor("order-42")).hasSize(1));
```

What a handler writes in `onCommit` happens once by itself; a call to another system needs `task.idempotencyKey()`.

## Chaos

`withChaos` runs a part of a test while things go wrong at random. The test must pass all the same:

```java
tester.withChaos(Chaos.random(), () -> {
    orders.place("order-1");
    tester.drain(ChargeHandler.class);
    assertThat(payments.chargesFor("order-1")).hasSize(1);
});
```

| Kind | What it does |
|---|---|
| `duplicateDeliveries` | Loses the commit of an attempt that is done, so the task runs again |
| `lostLeases` | Takes the lease from the node, so all that it runs is interrupted and runs again |
| `lateStarts` | Puts an attempt off for up to 10 seconds of the test's clock. Signals and timers of workflows come late |
| `jdbcErrors` | Lets statements and commits of handlers and `onCommit` hooks fail with a deadlock |
| `jitter` | Lets them wait a little, in real time |

All but `jitter` are on, with a probability that you can set. `Chaos.seeded(42).nothing().jdbcErrors(0.5)` turns on only one. None
uses up the attempts of a task. The retries of a workflow step do count the JDBC errors, of which a run gets at most two.

A failure prints the seed and what was done to which task. Repeat it with `Chaos.seeded(...)`, or with
`-Dvarde.test.chaosSeed=...`, which replaces the seed of every `Chaos`.

**What a seed repeats:** the decision for each place in each attempt of each task, which depends only on the seed, the topic, the
identifier and the place. **What it doesn't:** the timing of threads, which tasks a worker claims together, and the order in which
several workers take tasks. It also decides something else once your code pushes other identifiers or does other statements. A bug
that needs such timing may take several runs with the same seed; [manual processing](#manual-processing) leaves less to chance.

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
deserialize cleanly (use `ReproRedactor.builder().pseudonymize(salt)` when cross-step identifier equality matters). [Log lines](operations.md#log-lines-of-a-failed-attempt) keep
their time, level and logger, but not their message, unless you add `logMessages(FailureLogs::maskSecrets)` or a redactor of your own.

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
