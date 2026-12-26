# Workflows (`varde-workflow`)

> **Experimental.** The API and behaviour of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules). [Pipelines](pipelines.md) are part of `varde-core` and are
> not experimental.

A workflow is a sequence of named steps whose results are kept in Postgres. When a run is interrupted, retried or has to
wait, it goes on where it was, and the steps it has completed do not run again. There are two ways to write one:

| | |
|---|---|
| [A plain method](#workflows-as-plain-methods) | `if`, loops and variables between the steps. Start here |
| [The builder](#the-builder) | A chain of steps, where one call can do a step for many runs at once |

Both keep the same journal, and everything about [starting and operating runs](#starting-and-operating-runs) is the same.

## Workflows as plain methods

An interface names the workflow and says what it takes and returns. A method of a Spring bean does the work:

```java
@VardeName("order-fulfillment")
public interface OrderFlow extends WorkflowSpec<OrderRequest, Receipt> {}

@VardeWorkflow(spec = OrderFlow.class)
Receipt fulfil(OrderRequest order, Flow flow) {
    var customer = flow.step("load", () -> customers.find(order.customerId()));

    if (customer.isNew()) {
        flow.await("approval", Approval.class, Duration.ofDays(2));  // fails the run if nobody approves
    }

    var charge = flow.step("charge", () -> payments.charge(customer, order, flow.idempotencyKey()));
    flow.compensate("refund", () -> payments.refund(charge.id()));

    flow.sleep(Duration.ofHours(1));                                 // holds no thread, survives a deploy
    return flow.transact("paid", conn -> orders.markPaid(conn, charge));
}
```

```java
RunHandle<Receipt> run = workflows.start(OrderFlow.class, "order-42", request); // joins @Transactional
run.signal(new Approval("kari"));
Receipt receipt = run.await(Duration.ofMinutes(5));
```

The compiler checks the input and the result where a run is started, and the code that starts it needs only the interface. The
method takes a `Flow` and at most one input, and cannot be `@Transactional`. If its types do not fit the interface, the
application does not start.

For a small workflow, a name will do instead of an interface: `@VardeWorkflow("order-fulfillment")`, started with
`workflows.start("order-fulfillment", "order-42", request, Receipt.class)`. A wrong name or type then fails only when `start`
is called, and `startOrSignal` needs the interface.

Without Spring, to set options in code, or to have the compiler check the method against its types too, implement
`FlowHandler<I, O>` or give a lambda to the builder:

```java
WorkflowHandler<OrderRequest, Receipt> orderFlow = Workflow.forSpec(OrderFlow.class)
    .configure(opts -> opts.retention(Duration.ofDays(14)))
    .method((order, flow) -> { ... });
```

| Method of `Flow` | What it does |
|---|---|
| `step`, `stepList` | Runs code once and records what it returns. `StepOptions` has its retries and timeout |
| `transact`, `transactList`, `transactVoid` | SQL in the transaction that records the step, so it takes effect exactly once |
| `sleep`, `sleepUntil` | Waits without holding a thread |
| `await`, `awaitAny` | Waits for a [signal](#signals-and-waits), or for the first of several signals and timers. `await` throws `AwaitTimeoutException` when its time is up |
| `fork`, `joinAll` | Runs a branch at the same time, with a `Flow` of its own. `join()` gives its result, and `joinAll` those of several |
| `race` | Runs branches at the same time, and gives the result of [the first one to end](#branches) |
| `mapParallel`, `forEachParallel` | Runs a branch [for each item](#branches), with a limit on how many at once |
| `child`, `startChild` | [Runs of other workflows](#children) |
| `compensate` | Undoes the step or child before it if the run fails or is cancelled. The last one is undone first |
| `push`, `publish` | Pushes a task together with the record of the step, and sets what `run.query(...)` answers |
| `patched` | Whether the run takes [code that a change has added](#changing-a-plain-method) |
| `continueAsNew` | Starts the run over with a new input and an empty journal: `throw flow.continueAsNew(next)` |
| `now`, `runId`, `businessKey`, `workflowVersion` | Say something about the run, and the same each time |

**The method runs again from the top each time the run goes on**: after a wait, a retry or a crash. Calls that the run has
recorded give back what they gave the first time and do nothing. So the code between them must make the same choices each
time:

- Use the input and what the calls returned. Read everything else in a step: the clock, random numbers, the database, a
  configuration that may change. `flow.now()` is a time that stays the same.
- Do nothing between the steps that must not happen twice. The [dashboard](operations.md#workflow-runs) and `replay` run
  the method too, up to where the run waits.
- Use the `Flow` only on the method's own thread and not inside a step. For steps at the same time, use `fork`.

**Varde checks this.** Each call must be the one that the run recorded at the same place. If it is not, the run executes
nothing more. It is `STUCK`, nothing is undone, and its error names both lines:

```text
The code does not do what the run has done. After 'load' (Orders.java:31) the run went on with step 'charge' at
Orders.java:37, but the code now does step 'score' at Orders.java:34.
```

Fix the code and `revive` the run. Varde compares the kind, name and order of the calls, not what is inside a step: a step that
is recorded is not run to see if it would give the same. A place with nothing recorded after it has nothing to compare with
either, such as a wait without a timeout.

**Failures.** A step is tried as its `StepOptions` or the workflow's `retryPolicy` says. After the last time it throws a
`StepFailedException`, also each time the method runs again, so you can catch it and go on in another way. What the method
throws itself fails the run at once, and undoes what has a `compensate`. An `Error`, such as a class that is missing after a
bad deploy, is retried and then leaves the run `STUCK`.

**Results** are read back as the class they had. A list needs the class of its elements:
`flow.stepList("lines", Line.class, () -> ...)`. For other classes with type parameters, say the type:
`flow.step("prices", new TypeRef<Map<String, Price>>() {}, () -> ...)`. Without it the run is `STUCK`, and a test with
[`Workflow.runner`](#testing) shows that at once.

**Names may repeat.** In a loop, the second `charge` is recorded as `charge#2`.

### Branches

A branch does its steps at the same time as others, and gets a `Flow` of its own to do them with. The method does not end before
its branches have.

```java
var stock = flow.fork("stock", branch -> branch.step("reserve", () -> warehouse.reserve(order)));
var fraud = flow.fork("fraud", branch -> branch.step("score", () -> fraud.score(order)));
flow.joinAll(List.of(stock, fraud));  // or join() each, if they give different types

// For each line, at most 4 at a time
List<Label> labels = flow.mapParallel("line", order.lines(), 4, (branch, line) -> {
    branch.step("pick", () -> warehouse.pick(line));
    return branch.step("label", () -> printer.label(line));
});

// Whichever comes first
String answer = flow.race("answer",
    branch -> branch.await("reply", Reply.class).text(),
    branch -> {
        branch.sleep(Duration.ofDays(1));
        return "no reply";
    });
```

- **A race ends with the first branch that returns or throws**, and gives or throws the same. The others are interrupted. The
  steps they have completed stay, and are undone only if the run fails later. The run records the winner before it does anything
  more, so it is the same after a crash. Catch an exception in the branch if another branch should still have its chance.
- **A branch that sleeps does not cut a step short** that runs in another branch: the run hears of the time only when that step has
  ended. Give the step a `timeout` in its `StepOptions` for that.
- **The limit of `mapParallel` counts the items that have begun and not ended**, also those that wait for a signal. Without a
  limit, items that wait hold no others back, and `stepConcurrency` steps run at the same time.
- **When an item throws, no other begins.** The call throws what the first of them threw, with the others as suppressed
  exceptions, when all that had begun have ended. `retryFromFailure` then tries all that failed again.
- **The items must be the same each time the method runs**, in the same order. If their number has changed, the run is `STUCK`.

## The builder

Here the steps are a chain, and one step can work on many runs at once. Like in a [`Pipeline`](pipelines.md), they share a typed
`Workflow.Context`.

```java
@VardeName("order-fulfillment")
public interface OrderFlow extends WorkflowSpec<OrderRequest, Receipt> {}

record Stage(String status) {}

@Bean
WorkflowHandler<OrderRequest, Receipt> orderFlow(
        CustomerClient customers, Payments payments, OrderRepo orders) {
    return Workflow.forSpec(OrderFlow.class)
        .configure(opts -> opts.batchSize(50).concurrency(4).retention(Duration.ofDays(14)))
        .publish(new Stage("CHARGING"))

        // One call for all runs of the batch. Each run keeps its own customer
        .stepBatch("load-customers", Customer.class, (runs, _) -> {
            Set<String> ids = runs.stream().map(r -> r.input().customerId()).collect(toSet());
            Map<String, Customer> byId = customers.findAll(ids);
            return runs.stream().collect(toMap(Workflow.Run::id, r -> byId.get(r.input().customerId())));
        })

        // One call per run, for the runs of the batch at the same time
        .step("charge", Charge.class, (run, ctx) ->
                payments.charge(run.input(), ctx.require(run, Customer.class), run.idempotencyKey()))
            .retry(RetryPolicy.standard().attempts(5))
            .timeout(Duration.ofSeconds(10))
            .compensate("refund", (run, ctx) -> payments.refund(ctx.require(run, Charge.class).id()))

        .sleep("cooldown", Duration.ofHours(1))

        // SQL in the transaction that records the step, for all runs of the batch or, if that fails, for each on its own
        .transactBatch("mark-paid", Receipt.class, (conn, runs, ctx) ->
            orders.markPaidBatch(conn, runs, ctx))

        .sameKey("notify", OrderCompletedTopic.class, (run, ctx) -> ctx.require(run, Receipt.class))
        .publish(new Stage("DONE"))
        .returns(Receipt.class);
}
```

```java
RunHandle<Receipt> run = workflows.start(OrderFlow.class, "order-42", request); // joins @Transactional
run.query(Stage.class);                                                         // what was published last
Receipt receipt = run.await(Duration.ofMinutes(5));
```

You can also implement `WorkflowHandler<I, O>` on a class of your own. The starter registers `WorkflowHandler` beans and
gives you a `VardeWorkflows` bean; a `WorkflowHandlers.of(a, b)` bean registers several at once. Without Spring:

```java
VardeWorkflows workflows = VardeWorkflows.of(orderFlow);
Varde varde = Varde.builder(dataSource).codecs(jacksonCodecs).configure(workflows).build();
varde.start();
```

## How runs execute

A run executes when it gets a message: that it has started, a signal, that a timer is due, that a child has finished or
that it is cancelled. A node takes up to `batchSize` runs of a workflow at a time, 10 by default, and works on
`concurrency` such batches at once, 8 by default. A run goes on until it has to wait, fails or finishes.

- **What a run has done is committed before its next step starts.** If a node dies, only the step that was running runs
  again. So a step runs at least once: use `run.idempotencyKey()` for calls that must not repeat, or `transact`.
- **Batch steps wait for the others.** A run at a batch step waits until no other run of its batch can still get there,
  and then one call does the step for all of them.
- **Conditions, items, times and the inputs of children are recorded with what comes after them**, so their functions may
  run again. They should only read what earlier steps have stored. `prefetch` runs again each time a run goes on.

In a plain method, a step of a run waits for no other run.

## Steps of the builder

| Builder method | What it does |
|---|---|
| `step`, `doStep` | Runs once for each run. `step` stores its result in the context |
| `with` | A step that decides how the run goes on, with a `WorkflowDecision`: continue, complete, fail, retry after a while, or continue as new |
| `stepBatch`, `doBatch`, `withBatch` | The same, with one call for all runs that are at the step |
| `prefetch` | Loads what the next steps need for all runs that have one of them to do. Not recorded |
| `transact`, `transactVoid`, `transactBatch`, `transactBatchVoid` | SQL in the transaction that records the step, so it takes effect exactly once |
| `sleep`, `sleepUntil` | Waits without holding a thread |
| `await`, `awaitAny` | Waits for a signal, or for the first of several [signals and timers](#signals-and-waits) |
| `when` | Runs one of two branches |
| `parallel`, `race` | Runs branches at the same time, until all have completed or the first one has |
| `forEachParallel`, `mapParallel` | Runs steps for each item at the same time. `mapParallel` stores the results as a list |
| `child`, `startChild`, `awaitChild` | Runs of other workflows |
| `sameKey`, `push` | Pushes a Varde task together with the record of the step |
| `publish`, `clearState` | Sets what `run.query(...)` answers |
| `continueAsNew` | Starts the run over with a new input and an empty journal |
| `patched` | Steps for runs that get there with this code, and others for runs that had gone past: see [changing a workflow](#changing-a-workflow-while-runs-are-under-way) |
| `apply` | Adds the steps of a reusable fragment |

These apply to the step before them:

| Method | After | What it does |
|---|---|---|
| `retry`, `onError` | Steps | How often the step is tried, and what follows when it has failed for the last time |
| `timeout` | Steps, `await` | Interrupts the step, or ends the wait. A step that returns anyway counts |
| `compensate` | Steps, `child` | Undoes the step if the run fails or is cancelled. The last step is undone first |
| `concurrency` | `forEachParallel`, `mapParallel` | How many items may have begun and not completed. Without it, items that only wait do not hold others back |
| `where`, `onTimeout` | `await` | Which signals count, and what follows when none came in time |

A result is stored under its type. To store two of the same type, or a type with parameters such as `List<Order>`, use a
`Workflow.Key`:

```java
static final Workflow.Key<List<Order>> ORDERS = Workflow.Key.of("orders", new TypeRef<List<Order>>() {});

.step("load", ORDERS, (run, _) -> orders.find(run.input()))
.doStep("print", (run, ctx) -> print(ctx.require(run, ORDERS)))
```

In a `race`, the other branches are interrupted when one completes. The steps they have completed are undone only if the
run fails later.

## The two styles side by side

| Builder | Plain method |
|---|---|
| `step`, `doStep`, `transact`, `transactVoid` | `step`, `transact`, `transactVoid`; the result is a variable |
| `stepBatch`, `doBatch`, `withBatch`, `transactBatch`, `transactBatchVoid`, `prefetch` | **None.** A step is one call for one run |
| `with`, and `WorkflowDecision` | `return` completes the run, `throw` fails it, and `continueAsNew` starts it over. **None** for a retry after a time that the step chooses |
| `when` | `if` |
| `parallel` | `fork` and `joinAll` |
| `race` | `race`. When a branch throws, so does `race`, and you can catch that; in the builder, a branch that fails fails the run |
| `forEachParallel`, `mapParallel`, `concurrency` | `forEachParallel`, `mapParallel`. An item that fails lets those that have begun end; the builder interrupts them |
| `sleep`, `sleepUntil`, `await`, `awaitAny`, `timeout` | The same |
| `where` | **None** for `await`; `awaitAny` takes `Wait.signalWhere` |
| `onTimeout` | Catch `AwaitTimeoutException` |
| `retry`, `timeout` of a step | `StepOptions` |
| `onError` | Catch `StepFailedException` |
| `compensate` | The same |
| `child`, `startChild`, `awaitChild` | `child`, `startChild` and `join` |
| `sameKey`, `push` | `push` |
| `publish`, `clearState` | `publish`. **None** for `clearState` |
| `patched` | `if (flow.patched(...))` |
| `apply` | A method that takes the `Flow` |
| `workflows.admin().stepGraph(...)` | Empty, since the steps show only as a run does them |

## Signals and waits

```java
.await("approval", Approval.class)
    .where(Approval.class, (run, approval) -> approval.amount() >= run.input().amount())
    .timeout(Duration.ofDays(2))
    .onTimeout((_, _) -> WorkflowDecision.fail("nobody approved"))
```

```java
workflows.signal(runId, Approval.class, approval, webhookEventId); // or run.signal(approval)
```

A signal is stored and wakes the run in the caller's transaction. It stays until a step takes it, also when it comes before
the run waits for it, and signals are taken in the order they came. A signal with a deduplication key that the run has
seen is dropped. A run that gets many signals at the same time takes them all at once.

## Children

`child` starts a run and waits for its result; the run fails if the child does. `startChild` goes on at once, and
`awaitChild(name, startChild)` waits later. `ChildOptions.defaults()` gives the child a key of its own for each step and
cancels it with its parent; change that with `businessKey(...)` and `onParentCancel(...)`.

## Starting and operating runs

- **One run per business key.** `KeyUniqueness` says for how long: `FOREVER` (the default), `WHILE_OPEN` or
  `forDuration(window)` from when the run finishes. `start` returns the run that has the key, and `created()` says whether
  it is a new one.
- **In your own transaction**, use `workflows.on(connection).start(...)`, also from `task.onCommit(...)`. With the starter,
  plain `workflows.start(...)` joins `@Transactional`.
- **Headers**: `StartOptions.defaults().header(HeaderKey.TENANT_ID, tenant)` gives a run a header, which `flow.header(key)`
  reads. A run also gets the [headers that follow the work](tasks.md#headers-that-follow-the-work) from the task or run that
  starts it, and hands them on to its children and tasks. A step for a batch of runs pushes only with those that all its runs share.
- **Cancelling** sends the run a message. It takes effect when the run handles it, after the step that is running now.
  Children are cancelled with their parent, and then completed steps are undone.
- **`workflows.admin()`** (`WorkflowAdmin`) lists runs, shows a workflow's steps (`stepGraph`) and everything about one run
  (`details`), and can `cancel`, `terminate`, `revive`, `retryFromFailure`, `rerunFromStart` and
  `resetToStep(runId, stepPath)`. A run is `STUCK` when what it has stored cannot be read, or its plain method makes other
  calls than it has recorded; fix the code, then `revive` it. `stepGraph` is empty for a plain method, whose steps show only as
  it runs; `details` has the line of code of each.
  `signal(runId, signalName, payload, dedupKey)` sends a signal by its name, with a payload that the codec of its class
  reads, and `snapshot` and `replay` check code against a run (see [testing](#testing-new-code-against-runs-in-production)).
  The [dashboard](operations.md#workflow-runs) does all this too.
- **Finished runs** are deleted after `WorkflowOptions.retention`, 30 days by default.

`retryFromFailure` tries the step again that made a plain method fail, and forgets the steps that came after it there, such as
those in a `finally`.

### Limits

- **The journal is in the run's row, in a format that SQL cannot read.** Use `WorkflowAdmin.details` or the dashboard.
- **A run should not have hundreds of large results.** Each is written again now and then as the journal grows: 50 results of
  2 kB cost about 140 kB of WAL, 150 cost about 520 kB. Keep large documents elsewhere and store a reference, and use
  `continueAsNew` in workflows that go on forever.
- `continueAsNew` starts a new journal, so the steps of the round before are gone.
- `await` on a node that did not finish the run asks the database now and then, so it may hear a little later.

## Changing a workflow while runs are under way

Runs that sleep or wait for a signal go on with the code that is deployed when they wake up. A run finds its steps by their
paths, so code that adds steps after the ones a run has done, or changes what a step does, is fine. But a run that has gone
past a new step would now do it, and a run that has done a step that is gone loses what it stored. Put such a change in
`patched`:

```java
.step("charge", Charge.class, ...)
.patched("fraud-check", steps -> steps
    .step("score", Score.class, (run, ctx) -> fraud.score(run.input())))
.sleep("cool-off", Duration.ofHours(1))
```

A run that gets to `fraud-check` with this code runs `score`. One that had already recorded a step after it (completed it, or
waits for its timer or timeout) runs nothing there. A run that waits after the patch for a signal without a timeout has
recorded nothing there yet, so it takes the new steps. The journal keeps the choice, and the run keeps to it.

To change steps that runs have already done, give the old ones as the second branch; a step may be in both, with other code:

```java
.patched("invoice", steps -> steps.step("bill", Invoice.class, ...),
                    before -> before.step("pay", Receipt.class, ...))
```

The steps of both branches have the paths they would have without the patch. When no run that needs the old steps is left,
replace the patch with its new steps, and runs that took them go on as before. `WorkflowOptions.version`, which a run keeps from
when it started (`run.workflowVersion()`), is for changes that only new runs should see.

### Changing a plain method

The same goes for a plain method, but it stops a run that a change does not fit, instead of doing the steps that are new. Put
such a change in an `if`:

```java
if (flow.patched("fraud-check")) {
    var score = flow.step("score", () -> fraud.score(order));
    ...
}
```

It is true for a run that gets there with this code, and false for one that had recorded something after that point. To take a step
away, write `if (!flow.patched("no-more-gifts"))` around it. When no run is left that got false, remove the `if` and keep the new
steps. New steps at the end, and other code in a step, need no patch.

## Testing

- **In memory (no Postgres):** `Workflow.runner(handler)` runs one run or a batch (`run`, `runBatch`) in milliseconds. It
  answers waits with `withSignal`, children with `withChild`, and collects pushes in `pushedTasks`.
- **With Postgres:** `WorkflowTester.of(workflows, ext.tester())` drives runs on the [test clock](testing.md):
  `drive`, `driveAll`, `runToEnd` and `crashAfterEachStep`. With `@VardeTest` in Spring, `WorkflowTester` is a bean and
  runs are deleted between tests.
- **Fluent AssertJ assertions:** when `assertj-core` is on the test classpath, `WorkflowAssertions.assertThat(run)`
  (and `assertThat(outcome)` / `assertThat(workflows)`) asserts on status, output, error types, awaited signals
  (`isWaitingFor(Approval.class)`), published state, executed steps, and compensations, dumping a snapshot of the run's
  journal, signals, and status on failure:

```java
import static io.github.khopland.varde.workflow.WorkflowAssertions.assertThat;

tester().drive(run);
assertThat(run)
    .isWaitingFor(Approval.class)
    .executedSteps("validate")
    .publishedState(Stage.class, new Stage("VALIDATED"));
```

### Crashes and failing steps

Both of these work for plain methods and for the builder. They start one run for each case, and `run` is another number each time:

```java
workflows.assertSurvivesEveryCrash(OrderFlow.class, run -> new Order("order-" + run),
    run -> assertThat(payments.chargesFor("order-" + run)).hasSize(1));

workflows.assertCompensates(OrderFlow.class, run -> new Order("order-" + run),
    run -> assertThat(payments.chargesFor("order-" + run)).isEmpty());
```

`assertSurvivesEveryCrash` lets the node die before and after each step and compensation, and at
[each place that a task has](testing.md#crashes). The run must end with the same status as without a crash.

`assertCompensates` lets step 1 fail for good, then step 2, and so on, those of child workflows too. Each time, what had completed
must be undone in reverse order, and no compensation may throw. The step fails before its code runs. The `CompensationReport` that
it returns lists what was undone, and in `kept` the steps that had completed but have no compensation. If your workflow handles a
failure and completes, that run is only listed.

`WorkflowTester.scenario(...)` has more settings: send the signals that a run waits for in `whenStarted`, set the business key,
or repeat one case with `only(3)`:

```java
workflows.scenario(OrderFlow.class, run -> new Order("order-" + run))
    .whenStarted((handle, run) -> handle.signal(new Approval(true)))
    .assertCompensates(run -> assertThat(payments.chargesFor("order-" + run)).isEmpty());
```

`tester.withChaos(...)` works with workflows too; see [chaos](testing.md#chaos).

### Testing new code against runs in production

Before you deploy a change, check that the runs under way still fit it. Take a snapshot of some of them with
`workflows.admin().snapshot(runId)` (`RunSnapshot.text()`) or the dashboard's **Snapshot** button, and keep them with your
tests:

```java
@ParameterizedTest
@ValueSource(strings = {"order-42.run", "order-77.run"})
void newCodeFitsRunsInProduction(String file) throws IOException {
    RunSnapshot run = RunSnapshot.parse(Files.readString(Path.of("src/test/resources/runs", file)));
    Workflow.runner(new OrderFlow(...)).replay(run, codecs).assertCompatible();
}
```

`replay` goes through the run's journal with the new code and executes no step. `assertCompatible` fails if the code cannot read
the input or a stored result (the run would be `STUCK`), lacks a step the run has done (`UNKNOWN_STEP`), or would do a step
before one the run has already done (`OUT_OF_ORDER`: put it in `patched`). For a plain method, it fails if the method makes
other calls than the run has recorded (`CODE_CHANGED`), and says on which line. The `ReplayResult` also says where the run would go
on (`resumesAt`) and what each patch chose. `codecs` are those of the application; `typeAlias` on the runner reads classes that
have moved. `WorkflowTester.replay(snapshot)` does the same with the registered workflows and the engine's codecs.

A snapshot holds the run's input and what its steps stored, so treat it like the data it came from.

## Time-Travel Forking & Patching

Beyond `resetToStep` (which rewinds an ended or stuck run in place without editing values), `WorkflowAdmin` supports
production time-travel recovery with codec validation, `Replay` preflight checks, saga compensation guards, and
`varde.admin_action` audit logging:

- **`forkFromStep(sourceRunId, ForkOptions)`** (default & safest): creates a new run seeded with the sliced and
  optionally patched journal of any run (even `COMPLETED` or `WAITING`), leaving the original run untouched.
- **`patchAndResume(runId, PatchOptions)`**: rewinds a `STUCK` or terminal run in place with patched step outputs or
  input under strict `revision` fencing (`expectedRevision`), preserving `runId` and `businessKey`.
- **`previewFork` / `previewPatch`**: dry-run validation that decodes patched values against codecs, checks for
  already-executed compensations (rejected by default unless `RewindCompensationPolicy.REEXECUTE_UNDONE` is set),
  warns on dropped `TRANSACT`/`PUSH` steps and open child runs, and runs `Replay.of(...)` before committing.

```java
WorkflowAdmin admin = workflows.admin().by("kari");
var opts = WorkflowAdmin.ForkOptions.builder()
    .newBusinessKey("order-42-fork")
    .overrideStep("load", WorkflowAdmin.PatchedValue.json("{\"id\":\"c-9\",\"approved\":true}"))
    .expectedRevision(runInfo.revision())
    .reason("manual credit override")
    .build();

WorkflowAdmin.ForkPreview preview = admin.previewFork(runId, opts);
if (preview.valid()) {
    WorkflowAdmin.ForkResult forked = admin.forkFromStep(runId, opts);
}
```

In the dashboard (`varde-ui`), open any step in the flow inspector and click **Edit & fork** to preview and run a fork
or in-place patch, or click **Export repro** to download a redacted `.varde-repro.json` bundle for local JUnit replay
with `WorkflowRepro`.
