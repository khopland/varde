# Workflows (`varde-workflow`)

> **Experimental.** The API and behaviour of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules). [Pipelines](pipelines.md) are part of `varde-core` and are
> not experimental.

A workflow is a method whose named steps are kept in Postgres, with `if`, loops and variables between them. When a run is
interrupted, retried or has to wait, it goes on where it was, and the steps it has completed do not run again.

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
`WorkflowHandler<I, O>` or give a lambda to `Workflow.forSpec`:

```java
WorkflowHandler<OrderRequest, Receipt> orderFlow = Workflow.forSpec(OrderFlow.class)
    .configure(opts -> opts.retention(Duration.ofDays(14)))
    .method((order, flow) -> { ... });
```

The starter registers `WorkflowHandler` beans and gives you a `VardeWorkflows` bean; a `WorkflowHandlers.of(a, b)` bean registers
several at once. Without Spring:

```java
VardeWorkflows workflows = VardeWorkflows.of(orderFlow);
Varde varde = Varde.builder(dataSource).codecs(jacksonCodecs).configure(workflows).build();
varde.start();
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
| `patched` | Whether the run takes [code that a change has added](#changing-a-workflow-while-runs-are-under-way) |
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

## How runs execute

A run executes when it gets a message: that it has started, a signal, that a timer is due, that a child has finished or
that it is cancelled. A node takes up to `batchSize` runs of a workflow at a time, 10 by default, and works on
`concurrency` such batches at once, 8 by default. A run goes on until it has to wait, fails or finishes.

- **What a run has done is committed before its next step starts.** If a node dies, only the step that was running runs
  again. So a step runs at least once: use `flow.idempotencyKey()` for calls that must not repeat, or `transact`.
- **Runs of a batch share round trips, not steps.** What they have done is saved together where possible, but a step is one call
  for one run, and no run waits for another. To load something for many runs at once, let a [pipeline](pipelines.md) do it.

## Signals and waits

```java
try {
    Approval approval = flow.await("approval", Approval.class, Duration.ofDays(2));
} catch (AwaitTimeoutException e) {
    flow.step("remind", () -> mail.nobodyApproved(order));
    throw e; // fails the run, and undoes what it has done
}

// The first of several, and only the signals that a filter accepts
switch (flow.awaitAny("answer", Wait.signalWhere(Approval.class, a -> a.amount() >= order.amount()), Wait.timer(Duration.ofDays(2)))) {
    case WaitResult.Signalled signal -> approve(signal.payload(Approval.class));
    case WaitResult.TimedOut _ -> giveUp();
}
```

```java
workflows.signal(runId, Approval.class, approval, webhookEventId); // or run.signal(approval)
```

A signal is stored and wakes the run in the caller's transaction. It stays until a step takes it, also when it comes before
the run waits for it, and signals are taken in the order they came. A signal with a deduplication key that the run has
seen is dropped. A run that gets many signals at the same time takes them all at once.

## Children

`child` starts a run and waits for its result; it throws if the child fails. `startChild` goes on at once, and `join()` on what it
returns waits later. `ChildOptions.defaults()` gives the child a key of its own for each step and cancels it with its parent;
change that with `businessKey(...)` and `onParentCancel(...)`.

## Starting and operating runs

- **One run per business key.** `KeyUniqueness` says for how long: `FOREVER` (the default), `WHILE_OPEN` or
  `forDuration(window)` from when the run finishes. `start` returns the run that has the key, and `created()` says whether
  it is a new one.
- **In your own transaction**, use `workflows.on(connection).start(...)`, also from `task.onCommit(...)`. With the starter,
  plain `workflows.start(...)` joins `@Transactional`.
- **Headers**: `StartOptions.defaults().header(HeaderKey.TENANT_ID, tenant)` gives a run a header, which `flow.header(key)`
  reads. A run also gets the [headers that follow the work](tasks.md#headers-that-follow-the-work) from the task or run that
  starts it, and hands them on to its children and tasks.
- **Cancelling** sends the run a message. It takes effect when the run handles it, after the step that is running now.
  Children are cancelled with their parent, and then completed steps are undone.
- **`workflows.admin()`** (`WorkflowAdmin`) lists runs, shows everything about one run with the line of code of each step
  (`details`), and can `cancel`, `terminate`, `revive`, `retryFromFailure`, `rerunFromStart` and
  `resetToStep(runId, stepPath)`. A run is `STUCK` when what it has stored cannot be read, or its method makes other
  calls than it has recorded; fix the code, then `revive` it.
  `signal(runId, signalName, payload, dedupKey)` sends a signal by its name, with a payload that the codec of its class
  reads, and `snapshot` and `replay` check code against a run (see [testing](#testing-new-code-against-runs-in-production)).
  The [dashboard](operations.md#workflow-runs) does all this too.
- **Finished runs** are deleted after `WorkflowOptions.retention`, 30 days by default.

`retryFromFailure` tries the step again that made the method fail, and forgets the steps that came after it there, such as
those in a `finally`.

### Limits

- **The journal is in the run's row, in a format that SQL cannot read.** Use `WorkflowAdmin.details` or the dashboard.
- **A run should not have hundreds of large results.** Each is written again now and then as the journal grows: 50 results of
  2 kB cost about 140 kB of WAL, 150 cost about 520 kB. Keep large documents elsewhere and store a reference, and use
  `continueAsNew` in workflows that go on forever.
- `continueAsNew` starts a new journal, so the steps of the round before are gone.
- `await` on a node that did not finish the run asks the database now and then, so it may hear a little later.

## Changing a workflow while runs are under way

Runs that sleep or wait for a signal go on with the code that is deployed when they wake up. New steps at the end, and other code in
a step, are fine. But a run that has gone past a new step would now do it in the wrong place, so Varde stops the run instead: it is
`STUCK`. Put such a change in an `if`:

```java
if (flow.patched("fraud-check")) {
    var score = flow.step("score", () -> fraud.score(order));
    ...
}
```

It is true for a run that gets there with this code, and false for one that had recorded something after that point. The journal
keeps the choice, and the run keeps to it. A run that waits after the patch for a signal without a timeout has recorded nothing
there yet, so it takes the new steps.

To take a step away, write `if (!flow.patched("no-more-gifts"))` around it, and to replace one, put the old one in the `else`. When
no run is left that got false, remove the `if` and keep the new steps. `WorkflowOptions.version`, which a run keeps from when it
started (`flow.workflowVersion()`), is for changes that only new runs should see.

## Testing

- **In memory (no Postgres):** `Workflow.runner(handler)` does a run in milliseconds. It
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

Both of these start one run for each case, and `run` is another number each time:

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
the input or a stored result (`UNREADABLE`), or makes other calls than the run has recorded (`CODE_CHANGED`: put the change in
`patched`), and says on which line. The run would be `STUCK`. The `ReplayResult` also says where the run would go
on (`resumesAt`) and what each patch chose. `codecs` are those of the application; `typeAlias` on the runner reads classes that
have moved. `WorkflowTester.replay(snapshot)` does the same with the registered workflows and the engine's codecs.

A snapshot holds the run's input and what its steps stored, so treat it like the data it came from.
