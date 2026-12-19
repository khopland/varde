# Workflows (`varde-flow`)

A workflow is plain Java that survives restarts, retries and long waits. Each time a run is activated its code runs from
the start, and every `Flow` call that completed before returns its recorded result from the run's journal
(`varde.flow_event`) instead of running again.

```java
record Stage(String status) {}

@Component
public class OrderFulfillmentWorkflow implements WorkflowHandler<OrderRequest, Receipt> {
    private final Payments payments; // an interface
    private final OrderRepo orders;

    public OrderFulfillmentWorkflow(Payments payments, OrderRepo orders) {
        this.payments = payments;
        this.orders = orders;
    }

    @Override
    public Receipt run(Flow flow, OrderRequest req) throws Exception {
        flow.publish(new Stage("CHARGING"));
        Charge charge = flow.use(payments).charge(req.customerId(), req.totalCents()); // step "Payments.charge"
        flow.sleep(Duration.ofHours(1));                                               // parks; no thread held
        Receipt receipt = flow.transact("mark-paid", conn -> orders.markPaid(conn, req.orderId(), charge.id()));
        flow.publish(new Stage("DONE"));
        return receipt;
    }
}
```

```java
RunHandle<Receipt> run = flows.start(OrderFulfillmentWorkflow.class, "order-42", request); // joins @Transactional
run.query(Stage.class);                                                                    // what was published last
Receipt receipt = run.await(Duration.ofMinutes(5));
```

The starter registers `WorkflowHandler` beans and gives you a `VardeFlows` bean. Without Spring:

```java
VardeFlows flows = VardeFlows.of(new OrderFulfillmentWorkflow(payments, orders));
Varde varde = Varde.builder(dataSource).codecs(jacksonCodecs).configure(flows).build();
varde.start();
```

## Rules for workflow code

- **Make the same calls in the same order on every activation.** Get the time from `flow.now()` and random values from
  `flow.uuid()` and `flow.randomLong()`. Put everything else that can vary inside a step.
- **A mismatch stops the run.** If the code no longer matches the journal, the run becomes `STUCK` and keeps its journal.
  Deploy matching code and call `flows.admin().revive(runId)`. `flow.version(changeId, min, max)` lets old and new runs
  take different branches after a deploy.
- **Don't catch `Throwable` or `Error` around `Flow` calls.** Waiting unwinds the code with an `Error`.

## Steps

| Call | Runs |
|---|---|
| `use(service)` | Every method of the service's interfaces as a step |
| `step`, `run` | Your code, at least once |
| `call`, `callVoid` | The same, with an idempotency key (`<workflow>/<runId>/<seq>`, see below) to send to external APIs |
| `transact`, `transactVoid` | Your SQL exactly once, in the transaction that records the step |
| `push`, `coalesce`, `replace` | A task push, once |
| `all`, `mapParallel`, `race` | Branches at the same time, each with its own journal |
| `startChild`, `runChild` | Another workflow, linked to this run |
| `compensate` | Registers an undo action, run in reverse order if the run fails or is cancelled |
| `continueAsNew` | Starts over with new input and an empty journal, for long-running loops |

`StepOptions` gives a step its own retry policy and timeout, and `catchable(true)` lets the workflow catch its final
failure as a `StepFailedException`. A timeout interrupts the attempt and moves on, so an attempt that ignores the
interrupt can overlap the next one.

The idempotency key is the same on every retry of a step. After `continueAsNew` or `rerunFromStart` it also names the
generation (`<workflow>/<runId>/g1/<seq>`), and in a parallel branch the branch.

`race` ends as soon as one branch returns. The others are interrupted and record nothing more, but a step they had
already done stays done: register a `compensate` in the branch if it needs undoing when the run fails.

`startChild` with a business key that already names a run returns that run. If another run started it, this run checks
on it every 30 seconds instead of being woken when it finishes.

A workflow that throws is retried with `WorkflowOptions.retryPolicy`, replaying what is already done. After
`maxAttempts` failures in a row without progress the run ends as `FAILED`, and `await` throws `FlowFailedException`.

## Signals and waits

Signals are plain classes, named like topics:

```java
flows.signal(runId, Approval.class, approval, webhookEventId); // or run.signal(approval)
```

The signal is stored and the run is woken in the caller's transaction. A repeated deduplication key is dropped. The
workflow takes signals in arrival order:

```java
switch (flow.awaitAny(Wait.signal(Approval.class), Wait.timer(Duration.ofHours(24)))) {
    case WaitResult.Signalled s -> approve(s.payload(Approval.class));
    case WaitResult.TimedOut t -> expire();
    case WaitResult.ChildFinished c -> throw new IllegalStateException("no children");
}
```

`flow.await(Approval.class)` and `flow.await(Approval.class, timeout)` cover the simple cases, and `Wait.signalWhere`,
`Wait.until` and `Wait.child` the rest.

## Starting and operating runs

- **One run per business key.** `KeyUniqueness` is `FOREVER` (default), `WHILE_OPEN` or `forDuration(window)`. A
  duplicate start returns the existing run with `created() == false`.
- **`flows.admin()`** lists runs, shows journals, signals and children, and can `terminate`, `revive`,
  `retryFromFailure`, `rerunFromStart` or `resetToSeq`. `flows.cancel(runId, reason)` cancels and runs compensations,
  also for a run that gave up compensating. A run that stays `STUCK` after a cancel can only be ended with `terminate`.
- **`retryFromFailure`** keeps every completed step, also those that were compensated. To do those again, use
  `resetToSeq` or `rerunFromStart`. `resetToSeq` clears published state that only the removed entries had set.
- **Under the hood** each workflow has a `SINGULAR` topic `flow.<name>` keyed by run id, so a run has one activation at a
  time. Every journal write is fenced, so a paused node that lost its lease can't record anything.
- **`await`** is woken by `NOTIFY` from the node that finished the run and checks again every second.
- **Finished runs** are deleted after `WorkflowOptions.retention` (30 days), by a pass that each processing node makes
  every `runPruneInterval` (one hour).
- **`continueAsNew`** deletes the previous generations' journal and the signals they took. Signals with a deduplication
  key stay for the retention period, so that a repeated one is still dropped.

Inputs, outputs, step results and signals are stored with the engine's codecs. A step that returns a generic collection
needs `flow.use(...)` or a `TypeRef`.

## Testing

`FlowTester.of(flows, ext.tester())` drives runs on the [test clock](testing.md): `drive` goes as far as it can, `runToEnd`
skips timers and backoffs (also those of child runs the run waits on) and fails fast on a `STUCK` or
`COMPENSATION_FAILED` run, and `crashAfterEachStep` crashes the run after every journal entry and checks that each replay
reaches the same result.

With `@VardeTest` in Spring, `FlowTester` is a bean, and the reset after each test also deletes runs, so a `FOREVER`
business key can be started again in the next test.
