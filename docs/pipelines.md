# Pipelines and batches

## Pipelines

Use a `PipelineHandler<T>` when a handler is a few steps and some should run once for the whole batch. Each step gets what
the one before it returned, so the compiler checks the chain:

```java
@Component
public class OrdersHandler implements PipelineHandler<Order> {
    record WithCustomer(Order order, Customer customer) {}
    record Scored(Order order, Customer customer, Score score) {}

    // constructor, configure(...) and @VardeName work as in any handler

    @Override
    public Pipeline<Order> pipeline(Stage<Order, Order> start) {
        return start
            .check((task, order) -> order.cents() > 0 ? Decision.success() : Decision.filtered("empty order"))
            .fetchAll(Order::customerId, customers::findAll,               // one lookup per batch
                WithCustomer::new, Decision.filtered("no customer"))
            .then((task, x) -> new Scored(x.order(), x.customer(), scorer.score(x.order())))
            .sendAtEnd(AuditSender.class, (task, x) -> new AuditEvent(task.idempotencyKey(), x.score()))
            .finish((task, x) -> {
                task.onCommit(conn -> save(conn, x));
                return Decision.success();
            });
    }
}
```

| Step | What it does |
|---|---|
| `check` | Continues on `Decision.success()`; any other decision is final for that task |
| `then` | Turns the current value into the next one |
| `fetchAll` | Loads by key with one call for the batch; tasks whose key is missing get the decision you give |
| `parallel` | Makes two calls for a task at the same time and combines the results |
| `batch` | Makes one call for all tasks still active and returns one result per task, in order |
| `sendAtEnd` | Hands a message to a [`BatchSender`](#sending-once-per-batch), sent once the batch is decided |
| `finish` | Returns the final decision |

- **Failures stay small.** An exception in a per-task step retries that task only. One in `fetchAll` or `batch` retries
  the tasks still active.
- **`concurrency` counts batches.** Per-task steps run one task at a time within a batch, so raise `concurrency` or use
  `batch` when a step waits on a slow service.
- **Steps are not durable.** A retry starts from the first one. Use a [workflow](workflows.md) when finished steps must
  not run again.
- **Testing needs no database.**
  `Pipeline.of(new OrdersHandler(...)).handle(List.of(TestTask.of("order-1", order)))` runs the steps.

## Batch contexts

A `BatchContext` is created once per claimed batch, for any kind of handler, and reached with
`task.context(Type.class)`. Use it for lookups the batch shares, or to collect work and do it in one call at the end.

### Sending once per batch

Extend `BatchSender<M>`. `send` gets the messages of the tasks that succeeded:

```java
public final class AuditSender extends BatchSender<AuditEvent> {
    private final AuditClient client;

    public AuditSender(AuditClient client) { this.client = client; }

    @Override
    protected void send(List<AuditEvent> events) { client.sendAll(events); }
}

// On the builder, or as a Spring bean
builder.batchContext(BatchContextRegistration.of(AuditSender.class, (topic, tasks) -> new AuditSender(client)));

// In a handler; a pipeline uses sendAtEnd
task.context(AuditSender.class).add(task, new AuditEvent(task.idempotencyKey(), score));
```

`send` runs before the tasks commit. If it throws, the tasks with messages retry; if the commit fails afterwards, they
run and send again. Messages go out at least once, so include a key the receiver can deduplicate on. If a message must go
out only when the task commits, push it to a topic of its own instead.

### Your own context

Implement `BatchContext` directly:

- `apply(tasks, decisions)` sees every decision before the commit and may change them.
- `onCommit(succeeded)` returns a `CommitHook` for JDBC writes inside the completion transaction. Return `null` when there
  is nothing to write, which keeps the cheaper single-statement commit.
- `afterCommit(succeeded)` runs after the completion transaction commits and before `close()`, with only the tasks whose
  commit succeeded. Use it for best-effort side effects like cache invalidation or notifications. It does not run if the
  commit rolls back, and runtime exceptions are logged without affecting the committed tasks or remaining contexts.
- `BatchContextRegistration.builder(name, factory).bind(...).topics(...)` limits it to some topics or exposes it under
  several types.
