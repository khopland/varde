# Workflows (`varde-workflow`)

> **Experimental.** The API and behaviour of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules). [Pipelines](pipelines.md) are part of `varde-core` and are
> not experimental.

A workflow is a **batch-capable durable pipeline** backed by Postgres. Like [`Pipeline`](pipelines.md) in `varde-core`,
you declare a sequence of named steps that share a typed `Workflow.Context` and can process multiple ready runs together
in batches. Unlike an ephemeral `Pipeline`, every durable step is checkpointed in `varde.workflow_event` under its
unique step path, so completed steps never run again across crashes, retries, sleeps, or signal waits.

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

        // Durable batch step: 1 bulk call for all runs at this step; each run's Customer is persisted
        .stepBatch("load-customers", Customer.class, (runs, _) -> {
            Set<String> ids = runs.stream().map(r -> r.input().customerId()).collect(toSet());
            Map<String, Customer> byId = customers.findAll(ids);
            return runs.stream().collect(toMap(Workflow.Run::id, r -> byId.get(r.input().customerId())));
        })

        // Per-run durable step, concurrent across the batch on virtual threads
        .stepConcurrent("charge", Charge.class, (run, ctx) ->
                payments.charge(run.input(), ctx.require(run, Customer.class), run.idempotencyKey()))
            .retry(RetryPolicy.standard().attempts(5))
            .timeout(Duration.ofSeconds(10))
            .compensate("refund", (run, ctx) -> payments.refund(ctx.require(run, Charge.class).id()))

        .sleep("cooldown", Duration.ofHours(1))

        // Bulk SQL transaction: 1 tx commits all runs' SQL + checkpoints together (falls back to 1-by-1 on error)
        .transactBatch("mark-paid", Receipt.class, (conn, runs, ctx) ->
            orders.markPaidBatch(conn, runs, ctx))

        .sameKey("notify", OrderCompletedTopic.class, (run, ctx) -> ctx.require(run, Receipt.class))
        .publish(new Stage("DONE"))
        .returns(Receipt.class);
}
```

Or implement `WorkflowHandler<I, O>` directly on a `@Component` class, and group inline handlers with
`WorkflowHandlers.of(...)`:

```java
RunHandle<Receipt> run = workflows.start(OrderFlow.class, "order-42", request); // joins @Transactional
run.query(Stage.class);                                                         // what was published last
Receipt receipt = run.await(Duration.ofMinutes(5));
```

The starter registers `WorkflowHandler` and `WorkflowHandlers` beans and gives you a `VardeWorkflows` bean. Without Spring:

```java
VardeWorkflows workflows = VardeWorkflows.of(orderFlow);
Varde varde = Varde.builder(dataSource).codecs(jacksonCodecs).configure(workflows).build();
varde.start();
```

## Wave coalescing and batching

Each workflow's driver topic (`workflow.<name>`) claims up to `WorkflowOptions.batchSize` (default `10`) ready runs at
once, activates and loads them in bulk, and walks the compiled step graph in order. Runs waking up at an earlier step
checkpoint in one bulk fenced transaction and immediately coalesce with runs waiting at the next step.

## Steps

| Builder method | Runs |
|---|---|
| `step`, `doStep`, `with` | Per-run durable step, at least once; `step` persists its result into `Workflow.Context` |
| `stepConcurrent`, `doStepConcurrent` | Per-run durable step running concurrently across the batch on virtual threads |
| `stepBatch`, `doBatch`, `withBatch` | Durable batch step: runs once for all runs currently at this step, checkpoints in bulk |
| `prefetch` | Ephemeral per-activation batch lookup (not persisted to Postgres) |
| `transact`, `transactVoid` | Per-run SQL inside the transaction that records the checkpoint (exactly once) |
| `transactBatch`, `transactBatchVoid` | Bulk SQL + checkpoints in one transaction, falling back to 1-by-1 if the batch tx fails |
| `sleep`, `sleepUntil` | Durable timer; parks runs in bulk without holding threads |
| `await`, `awaitAny` | Waits for signals (`await("approval", Approval.class, w -> w.timeout(...).where(...).onTimeout(...))`) or composite `Wait` conditions |
| `when` / `otherwise` | Conditional sub-pipeline (`when(name, cond, thenBranch, elseBranch)` or `.otherwise(...)`); splits the batch and rejoins after |
| `parallel`, `race`, `forEachParallel`, `mapParallel` | Concurrent durable branches and ordered fan-out/fan-in on virtual threads (`mapParallel` collects results into a `Workflow.Key<List<B>>`) |
| `child`, `startChild`, `awaitChild` | Linked child workflows |
| `sameKey`, `push` | Enqueues a Varde task atomically with the checkpoint |
| `publish`, `clearState` | Updates live queryable state in `varde.workflow_run.state_json` |
| `continueAsNew` | Restarts the run in a fresh generation with new input |
| `apply` | Reusable step fragments |

Attach `.retry(policy)`, `.timeout(duration)`, `.onError(...)`, and `.compensate(name, undo)` directly after the step
they apply to.

Every step receives `Workflow.Run<I>` (with `run.idempotencyKey()`, `run.now()`, `run.uuid()`) and `Workflow.Context`
(`require`/`probe`/`register` with `Class<C>` or `Workflow.Key<C>`, mirroring `Pipeline.Context`).

## Signals and waits

```java
workflows.signal(runId, Approval.class, approval, webhookEventId); // or run.signal(approval)
```

Signals are stored and the run is woken in the caller's transaction. Repeated deduplication keys are dropped.

## Starting and operating runs

- **One run per business key.** `KeyUniqueness` is `FOREVER` (default), `WHILE_OPEN` or `forDuration(window)`.
- **`workflows.admin()`** (`WorkflowAdmin`) lists runs, exposes the static step graph (`stepGraph(workflowName)`),
  inspects journals/signals/children/state, and supports `cancel`, `terminate`, `revive`, `retryFromFailure`,
  `rerunFromStart`, and `resetToStep(runId, stepPath)`.
- **Finished runs** are deleted after `WorkflowOptions.retention` (30 days) by a periodic pass (`runPruneInterval`).

## Testing

- **In memory (no Postgres):** `Workflow.runner(handler)` runs single runs or batches (`run` / `runBatch`) in
  milliseconds with stubbed signals (`withSignal`), child workflows (`withChild`), and captured task pushes
  (`pushedTasks`).
- **With Postgres:** `WorkflowTester.of(workflows, ext.tester())` drives runs on the [test clock](testing.md):
  `drive`, `driveAll`, `runToEnd`, and `crashAfterEachStep`. With `@VardeTest` in Spring, `WorkflowTester` is a bean
  and workflow runs are wiped between tests.
