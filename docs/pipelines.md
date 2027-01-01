# Pipelines and batches

## Pipelines

Pipelines are in a module of their own, `varde-pipeline`:

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-pipeline</artifactId>
</dependency>
```

Use a `PipelineHandler<T>` when a handler runs a sequence of steps and some steps should run once for the whole claimed
batch. Every step receives a per-batch `Pipeline.Context` to pass values to later steps (`register`, `require`, `probe`)
and read registered [`ClaimContext`](#batch-contexts) helpers.

You can declare a pipeline inline as a `@Bean` for a `TopicRef<T>` with `Pipeline.forTopic(...)`:

```java
public static final TopicRef<Order> ORDERS = TopicRef.of("orders", Order.class);

record Customers(Map<String, Customer> byId) {}
record RiskScore(int points) {}

@Bean
PipelineHandler<Order> ordersPipeline(CustomerClient customers, RiskScorer scorer) {
    return Pipeline.forTopic(ORDERS)
        .configure(opts -> opts.batchSize(100).pollInterval(Duration.ofSeconds(1)))
        .skipIf("empty order", (task, _) -> task.payload().cents() <= 0)
        .prefetch("customers", (tasks, ctx) -> {
            Set<String> ids = tasks.stream().map(t -> t.payload().customerId()).collect(toSet());
            ctx.register(Customers.class, new Customers(customers.findAll(ids)));
        })
        .with("require-customer", (tasks, ctx) -> {
            Customers loaded = ctx.require(Customers.class);
            Map<Long, Decision> decisions = new HashMap<>();
            for (Task<Order> task : tasks) {
                if (!loaded.byId().containsKey(task.payload().customerId())) {
                    decisions.put(task.id(), Decision.filtered("no customer"));
                }
            }
            return decisions;
        })
        .doEach("score", (task, ctx) ->
            ctx.register(task, RiskScore.class, scorer.score(task.payload())))
        .sendAtEnd(AuditSender.class, (task, ctx) ->
            new AuditEvent(task.idempotencyKey(), ctx.require(task, RiskScore.class)))
        .onCommit("persist", (conn, task, ctx) -> {
            Customer c = ctx.require(Customers.class).byId().get(task.payload().customerId());
            save(conn, task.payload(), c);
        })
        .build();
}
```

Or implement `PipelineHandler<T>` directly on a `@Component` class. Step names are optional on every step method:

```java
@Component
public class OrdersHandler implements PipelineHandler<Order> {
    @Override
    public TopicRef<Order> topic() {
        return ORDERS;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.batchSize(100);
    }

    @Override
    public Pipeline<Order> pipeline(Pipeline.Builder<Order> steps) {
        return steps
            .withEach((task, _) -> task.payload().cents() > 0
                ? Decision.success() : Decision.filtered("empty order"))
            .withEach((task, _) -> {
                task.onCommit(conn -> save(conn, task.payload()));
                return Decision.success();
            })
            .build();
    }
}
```

| Builder method | What it does |
|---|---|
| `withEach([name,] (task, ctx) -> decision)` | Runs once per active task. Continues on `Decision.success()`; any other decision stops that task |
| `doEach([name,] (task, ctx) -> ...)` | Runs once per active task without returning a decision (always continues unless it throws) |
| `withEachConcurrent([name,] [maxConcurrency,] (task, ctx) -> decision)` | Runs active tasks concurrently on virtual threads, capped at `maxConcurrency` per batch (defaults to `stepConcurrency`, `16`) |
| `doEachConcurrent([name,] [maxConcurrency,] (task, ctx) -> ...)` | Concurrent void variant of `doEach`, capped at `maxConcurrency` per batch (defaults to `stepConcurrency`, `16`) |
| `stepConcurrency(maxConcurrency)` | Sets the default per-batch cap for `withEachConcurrent` and `doEachConcurrent` steps in this pipeline (default `16`) |
| `with([name,] (tasks, ctx) -> decisions)` | Runs once for all active tasks. Tasks absent from the map or mapped to `Decision.success()` continue |
| `prefetch([name,] (tasks, ctx) -> ...)` | Runs once for all active tasks without changing decisions, typically to register batch data on `ctx` |
| `deduplicate([name])` / `deduplicateBy([name,] (task, ctx) -> key)` | Keeps the latest active task (highest `task.id()`) for each non-null key and marks older duplicates in the batch filtered |
| `skipIf([name, [reason,]] (task, ctx) -> skip)` | Marks active tasks where the predicate returns `true` as `Decision.filtered(reason)`; tasks returning `false` continue |
| `parallel(branch -> ..., branch -> ...)` | Runs two or more branches concurrently on virtual threads over the active batch. Each branch has its own sequential steps; per-task decisions merge with `Decision.merge` at the join |
| `onCommit([name,] (conn, task, ctx) -> ...)` | Registers a `Task.onCommit` hook for each active task, executed on Varde's completion transaction when the task succeeds |
| `onCommitBatch([name,] (conn, tasks, ctx) -> ...)` | Runs once on Varde's completion transaction with every active task committing as `Decision.success()` (falls back to single-task lists if a batch commit fails) |
| `sameKey([name,] topic [, (task, ctx) -> payload])` | Stages a downstream push reusing each active task's identifier (returning `null` skips pushing) |
| `push([name,] (task, ctx) -> draft)` | Stages a custom `TaskDraft` for each active task (returning `null` skips pushing) |
| `sendAtEnd([name,] Sender.class, (task, ctx) -> msg)` | Hands a message to a [`ClaimSender`](#sending-once-per-batch), sent once the batch is decided |
| `context(Type.class, factory)` / `context(reg)` | Registers a pipeline-local `ClaimContext` created once per claimed batch for this topic |
| `requireContext(Type.class)` | Verifies at `Varde.start()` that an engine-level or pipeline-local registration provides `Type` |
| `apply(builder -> ...)` | Runs a reusable helper that can register contexts and add steps in one call |

`Pipeline.Context` methods:

- `register(Type.class, value)`, `require(Type.class)`, `probe(Type.class)` for batch-wide values. `require` and `probe`
  also resolve any registered `ClaimContext`.
- `register(task, Type.class, value)`, `require(task, Type.class)`, `probe(task, Type.class)` for per-task values.
- To store several values of the same Java type, name each with a `Pipeline.Context.Key`
  (`var PAYER = Pipeline.Context.Key.of("payer", Part.class); ctx.register(task, PAYER, p); ctx.require(task, PAYER)`).
  Two keys with the same name and type are the same key.
- Safe for concurrent calls from `parallel(...)`, `withEachConcurrent(...)`, and `doEachConcurrent(...)` steps.

- **Step names power observability and failure diagnostics.** Every step opens
  `VardeObserver.openStepScope(topic, stepName)`. With `varde-micrometer`, that sets MDC `varde.step`, times
  `varde.pipeline.step.duration`, and opens a Micrometer Observation (`varde.step`, named after the step). Non-success outcomes
  (`TaskEvent.Retried`, `DeadLettered`, `Filtered`, `Suspended`, `Later`) carry the deciding `step()`, and persisted
  retry and dead-letter errors are prefixed with `[step:<name>] `.
- **Failures stay small.** An exception in a per-task step (`withEach`, `doEach`, `withEachConcurrent`,
  `doEachConcurrent`, `deduplicateBy`, `skipIf`, `onCommit`, `sameKey`, `push`, `sendAtEnd`) retries that
  task only. One in `with` or `prefetch` retries every task still active. Inside `parallel`, each branch follows
  the same rules without aborting sibling branches, and per-task decisions merge with `Decision.merge` at the join
  (recording the winning branch step on outcomes and errors).
- **Concurrent steps and thread safety.** `Pipeline.Context` and `ClaimSender` are thread-safe. If a
  `withEachConcurrent`, `doEachConcurrent`, or `parallel` step calls a custom `ClaimContext`, that `ClaimContext` must
  be thread-safe. Tasks in the same batch with identical identifiers can also run at the same time in a concurrent step,
  so add `deduplicate()` beforehand when same-key work must not overlap.
- **`concurrency` counts batches.** Sequential per-task steps run one task at a time within a batch, so raise
  `concurrency`, use `with` / `prefetch`, or use `withEachConcurrent` / `doEachConcurrent` when a step waits on a slow
  service.
- **Steps are not durable.** A retry starts from the first step. When a finished step must not run
  again, use [`task.once`](long-tasks.md#steps-that-run-once) in it, or push a follow-up task for what comes after it.
- **Testing needs no database.**
  `Pipeline.of(handler).handle(List.of(TestTask.of("order-1", order)))` runs the steps, including pipeline-local
  `context(...)` lifecycles.

## Batch contexts

A `ClaimContext` is created once per claimed batch, for any kind of handler, and reached with
`task.context(Type.class)`. Use it for lookups the batch shares, or to collect work and do it in one call at the end.

### Sending once per batch

Extend `ClaimSender<M>`. `send` gets the messages of the tasks that succeeded:

```java
public final class AuditSender extends ClaimSender<AuditEvent> {
    private final AuditClient client;

    public AuditSender(AuditClient client) { this.client = client; }

    @Override
    protected void send(List<AuditEvent> events) { client.sendAll(events); }
}

// On the builder, as a Spring bean, or via .context(...) on a pipeline
builder.claimContext(ClaimContextRegistration.of(AuditSender.class, (topic, tasks) -> new AuditSender(client)));

// In a handler; a pipeline uses sendAtEnd
task.context(AuditSender.class).add(task, new AuditEvent(task.idempotencyKey(), score));
```

`send` runs before the tasks commit. If it throws, the tasks with messages retry; if the commit fails afterwards, they
run and send again. Messages go out at least once, so include a key the receiver can deduplicate on. If a message must go
out only when the task commits, push it to a topic of its own instead.

### Your own context

Implement `ClaimContext` directly:

- `apply(tasks, decisions)` sees every decision before the commit and may change them.
- `onCommit(succeeded)` returns a `CommitHook` for JDBC writes inside the completion transaction. Return `null` when there
  is nothing to write, which keeps the cheaper single-statement commit. If it throws, the tasks commit one by one, and
  those it throws for have failed.
- `afterCommit(succeeded)` runs after the completion transaction commits and before `close()`, with only the tasks whose
  commit succeeded. Use it for best-effort side effects like cache invalidation or notifications. It does not run if the
  commit rolls back, and runtime exceptions are logged without affecting the committed tasks or remaining contexts.
- `ClaimContextRegistration.builder(name, factory).bind(...).topics(...)` limits it to some topics or exposes it under
  several types.
- **Make custom contexts thread-safe.** Multiple virtual threads in the same batch can call a `ClaimContext` at once
  (for `TopicHandler` batches with `batchSize > 1`, and for `Pipeline` steps using `withEachConcurrent`,
  `doEachConcurrent`, or `parallel`). Back mutable state with concurrent collections such as `ConcurrentHashMap`.

