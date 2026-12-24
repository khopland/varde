# Workflows (`varde-workflow`)

> **Experimental.** The API and behaviour of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules). [Pipelines](pipelines.md) are part of `varde-core` and are
> not experimental.

A workflow is a sequence of named steps whose results are kept in Postgres. When a run is interrupted, retried or has to
wait, it goes on where it was, and the steps it has completed do not run again. Like a [`Pipeline`](pipelines.md), its
steps share a typed `Workflow.Context`, and one step can work on many runs at once.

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

## Steps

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
- **Cancelling** sends the run a message. It takes effect when the run handles it, after the step that is running now.
  Children are cancelled with their parent, and then completed steps are undone.
- **`workflows.admin()`** (`WorkflowAdmin`) lists runs, shows a workflow's steps (`stepGraph`) and everything about one run
  (`details`), and can `cancel`, `terminate`, `revive`, `retryFromFailure`, `rerunFromStart` and
  `resetToStep(runId, stepPath)`. A run is `STUCK` when what it has stored cannot be read; fix the code, then `revive` it.
  `signal(runId, signalName, payload, dedupKey)` sends a signal by its name, with a payload that the codec of its class
  reads, and `snapshot` and `replay` check code against a run (see [testing](#testing-new-code-against-runs-in-production)).
  The [dashboard](operations.md#workflow-runs) does all this too.
- **Finished runs** are deleted after `WorkflowOptions.retention`, 30 days by default.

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

## Testing

- **In memory (no Postgres):** `Workflow.runner(handler)` runs one run or a batch (`run`, `runBatch`) in milliseconds. It
  answers waits with `withSignal`, children with `withChild`, and collects pushes in `pushedTasks`.
- **With Postgres:** `WorkflowTester.of(workflows, ext.tester())` drives runs on the [test clock](testing.md):
  `drive`, `driveAll`, `runToEnd` and `crashAfterEachStep`. With `@VardeTest` in Spring, `WorkflowTester` is a bean and
  runs are deleted between tests.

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
before one the run has already done (`OUT_OF_ORDER`: put it in `patched`). The `ReplayResult` also says where the run would go
on (`resumesAt`) and what each patch chose. `codecs` are those of the application; `typeAlias` on the runner reads classes that
have moved. `WorkflowTester.replay(snapshot)` does the same with the registered workflows and the engine's codecs.

A snapshot holds the run's input and what its steps stored, so treat it like the data it came from.
