# Tasks

A **topic** is a named queue. A **task** is one row in it, with an identifier (your business key), a payload and
optional headers. A **handler** runs a topic's tasks and returns a **decision**.

## Topics and handlers

A topic is identified by a `TopicRef<T>` constant — one place for the topic name in Postgres and its payload type:

```java
public final class Topics {
    public static final TopicRef<OrderPlaced> ORDERS = TopicRef.of("orders", OrderPlaced.class);
    public static final TopicRef<Void> NOTIFY_ORDER = TopicRef.keyOnly("notify-order");
}
```

Register handlers inline on `Varde.Builder` (or via a `VardeConfigurer` bean in Spring), or as `TopicHandler<T>` /
`BatchTopicHandler<T>` Spring beans:

| Interface | Use it for |
|---|---|
| `TopicHandler<T>` | One task at a time (use `TopicRef<Void>` / `TopicRef.keyOnly(...)` for key-only tasks) |
| `BatchTopicHandler<T>` | A whole claimed batch at once |
| `PipelineHandler<T>` | Named per-task and batch steps built with `Pipeline.Builder` or `Pipeline.forTopic(...)`; see [pipelines](pipelines.md) |

Inline registration with `VardeConfigurer` (Spring) or `Varde.Builder`:

```java
@Bean
VardeConfigurer orderHandlers(OrderService orders) {
    return varde -> varde
        .topic(Topics.ORDERS, opts -> opts.concurrency(8).batchSize(50),
            task -> orders.persist(task.payload()))
        .topic(Topics.NOTIFY_ORDER,
            task -> orders.notifyKey(task.identifier()));
}
```

Or as standalone `@Component` / `@Bean` classes:

```java
@Component
public class OrdersHandler implements TopicHandler<OrderPlaced> {
    @Override
    public TopicRef<OrderPlaced> topic() {
        return Topics.ORDERS;
    }

    @Override
    public Decision handle(Task<OrderPlaced> task) {
        return orders.persist(task.payload());
    }
}
```

**Payloads.** `task.payload()` is `@Nullable`. For topics that always carry a payload, `task.requirePayload()` returns
the non-null payload or throws `IllegalStateException`, avoiding null checks in `@NullMarked`/NullAway or Kotlin handlers.

**Names.** Postgres stores the topic name from `TopicRef`. Because the name lives in `TopicRef`, renaming or moving
handler classes never orphans queued tasks.

**Producer and consumer in different services.** Put the `TopicRef<T>` constants in a shared module. The producer
pushes with `varde.push(Topics.ORDERS, ...)` (or declares `builder.producerTopic(Topics.ORDERS)`), which never
overwrites the consumer's settings.

**Registration** ends at `varde.start()`; registering later throws.

## Pushing

```java
varde.push(Topics.ORDERS, "order-42", order);       // always a new task
varde.coalesce(Topics.STATS, "customer-7", stats);  // merge into one that is waiting and never ran
varde.replace(Topics.PRICES, "sku-1", price);       // cancel ready/scheduled/suspended and dead letters, then add this

varde.draft(Topics.ORDERS, "order-42", order)
    .delay(Duration.ofMinutes(10))
    .ttl(Duration.ofHours(1))
    .header("source", "web")
    .push();
```

`replace` needs the topic declared with `TopicOptions.builder().replaceable(true)` (or
`varde.topics.<name>.replaceable=true`), and is refused on any other. That indexes the topic's queued tasks by key, which
costs each of its pushes an index entry, so topics that never replace don't pay for it. [Signals](#wait-for-a-signal) need it too. `replace` also clears any dead
letters of the key (recording them as `CANCELLED` with their `lastError` preserved), which pairs with `LaneBlocking` to unblock a key when fresh state arrives. To leave `SUSPENDED` tasks and dead letters alone, push a draft
with `.insertion(Insertion.REPLACE_WAITING)`, which cancels only the `READY` and `SCHEDULED` ones.
Changing `replaceable` is a stored-settings change: bump `settingsVersion` with it.

A draft also takes `runAt`, `priority`, `dedupKey` (a second push with the same key is dropped while the first is queued
or running), `debounce(quietPeriod, maxWait)`, `batch`, `suspended(reason)` and, for `FAIR` topics, `fairnessKey` (see [fair ordering](#fair-ordering)).
`pushAll` sends many in one transaction.

**Merging coalesced payloads.** Plain `coalesce` keeps the latest payload. To accumulate payloads instead (such as
merging sets of changed fields or summing deltas), pass a merge function:

```java
varde.coalesce(Topics.STATS, "customer-7", delta, Stats::merge);

varde.draft(Topics.STATS, "customer-7", delta)
    .delay(Duration.ofSeconds(5))
    .coalesce(Stats::merge);
```

When no never-claimed coalescable task is waiting for the identifier, the incoming payload is inserted directly without
calling the merger. When one is already waiting, Varde locks that row (`FOR UPDATE`), decodes its payload with the
topic's `PayloadCodec`, invokes `merge.apply(existing, incoming)`, re-encodes the result, and updates the row inside
the same transaction (keeping the highest priority, the earlier `runAt`, and any signals already delivered). If the
waiting task is claimed or cancelled concurrently, Varde retries and inserts a fresh waiting task behind it. Throwing
from the merge function rolls back the transaction and leaves the existing task untouched. It works with
`varde.on(connection)`, `Topic<T>`, `Task.coalesce(...)` / `TopicScope` staging, and `.debounce(quietPeriod, maxWait)`,
reuses `coalesce`'s partial unique index, and adds no cost to ordinary pushes or plain `coalesce`.

**Debouncing rapid updates.** `coalesce` is leading-edge: later pushes keep the earlier `runAt`. To collapse a burst of
updates for a key until it goes quiet, use `debounce(quietPeriod, maxWait)`:

```java
varde.draft(Topics.REINDEX, documentId, payload)
    .debounce(Duration.ofSeconds(5), Duration.ofSeconds(30))
    .push();
```

Each push for the same identifier merges into the waiting, never-claimed task (taking the latest payload and headers,
the highest priority, and keeping any signals already delivered) and slides `runAt` forward by `quietPeriod`, capped at
`maxWait` from the first push so a constantly updated key still runs on time. Once a worker claims the task, later
pushes enqueue a fresh debounced task behind it. Debouncing reuses `coalesce`'s partial unique index and needs no
`replaceable` option. It cannot be combined with `delay`, `runAt`, `dedupKey`, `suspended`, `batch`, or another
insertion mode.

**Deduplicating for a time window.** `dedupKey(key, window)` drops every windowed push of the key for `window` after the
one that went through, even once its task has finished, so at most one task per key and window is enqueued:

```java
varde.draft(Topics.REPORTS, "customer-7", request)
    .dedupKey("daily-report:customer-7", Duration.ofHours(24))
    .push();
```

A dropped push returns `DEDUPLICATED` with the id of the task that took the window. The window is claimed in the push's
transaction, so a push that rolls back leaves the key free. While that task is still queued or running it keeps
deduplicating the key after its window has ended, as `dedupKey(key)` does. Windows follow Varde's database clock (and
`VardeTester.advanceClock`). A window is part of its task: if the task finishes first, a small row in
`varde.task_outcome` keeps the key taken until housekeeping deletes it after the window. Pushes without a window write
nothing extra.

With the Spring starter, a push joins the active `@Transactional`. A push from an `afterCommit` callback comes too late for
that, so it commits by itself. This works for every transaction manager that is a bean; for any other, call
`SpringTransactionBinding.watch(transactionManager)` once, or such a push may be lost. Without Spring, use
`varde.on(connection)` (which has the same `push`, `replace`, `coalesce` and `draft` shortcuts) and call `afterCommit()` on it once you have committed. Without that call, workers find the tasks on
their next poll. A `TransactionBinding` lets pushes join the transactions of
[another framework](configuration.md#other-frameworks).

**Withdrawing work.** `varde.cancelPending(topic, identifier)` cancels every ready or scheduled task for the identifier
that was never claimed, in your transaction, and returns how many. Tasks that ran before, including those waiting to
retry, are left alone. On a topic that isn't replaceable it scans the topic's waiting tasks, which is slow on a large
backlog.

### Headers that follow the work

A header can go along from a task to everything that comes of it, such as the tenant or a correlation id:

```java
Varde varde = Varde.builder(ds)
    .propagateHeaders(HeaderKey.TENANT_ID, HeaderKey.CORRELATION_ID)
    .build();

// where work comes in, such as a servlet filter: each push in here gets the header
TopicScope.callWithHeader(HeaderKey.TENANT_ID, tenant, () -> chain.proceed(request));

// in any handler down the line
String tenant = task.requireHeader(HeaderKey.TENANT_ID);
```

With Spring, name them in `varde.headers.propagate`. Follow-up tasks get these headers from the task that pushes them. A
header that a push sets itself wins. What isn't named there stays on its own task.

`TENANT_ID`, `CORRELATION_ID` and `ACTOR_ID` are also in the MDC while a handler runs, as `tenantId`, `correlationId` and
`actorId`. For a key of your own, use `HeaderKey.ofUuid("order-ref").withMdcKey("orderRef")`, or `varde.headers.mdc`. A handler
that takes a batch has only the values that all its tasks share.

### Changing a payload type

Adding a field that may be null needs nothing. For any other change, tasks of the old release may still wait in the queue or
among the dead letters, and in a rolling deploy older nodes still push them. Either:

- use a `PayloadCodec` of your own that reads both forms, or
- give the new type a topic of its own, and keep the old handler until its topic is empty.

Before the deploy, [check that the new release can read](operations.md#check-payloads-before-a-deploy) what is in the queue. An
old node that can't read a new payload [puts the task back](#decisions) for a newer one.

## Follow-up tasks

Pushing from inside a handler stages the task and inserts it in the transaction that completes the current one, only if
that one succeeds. A retry, dead letter or lost claim leaves no orphans. ([`saveCursor`](#long-tasks) inserts them earlier.)

```java
@Override
public Decision handle(Task<OrderPlaced> task) {
    task.onCommit(conn -> markOrderPaid(conn, task.payload().orderId()));
    varde.push(Topics.SHIPMENTS, task.identifier(), new Ship(task.payload().orderId()));
    return Decision.success();
}
```

`task.push(...)` does the same explicitly, and `Decision.next(Topics.SHIPMENTS, payload)` pushes with the same
identifier and succeeds. Children carry `parentId` and `rootId`, which `VardeAdmin.lineage` follows.

To write with JPA, or with services that have a transaction of their own, [finish the task there](#finish-in-your-own-transaction).

If a commit hook throws, or a follow-up can't be inserted, nothing of the transaction is kept and the attempt has failed,
just as if the handler had thrown: the topic's `retryPolicy` decides whether and when it runs again.

**Other libraries in commit hooks.** The connection that `onCommit` gets is an ordinary one, so a library that takes one
works, such as jOOQ. Leave committing, rolling back and closing it to Varde:

```java
task.onCommit(conn -> DSL.using(conn, SQLDialect.POSTGRES).update(ORDERS).set(ORDERS.PAID, true).execute());
```

For Spring JDBC, `varde-spring-boot-starter` has:

- `VardeCommitHooks.jdbcClient(jdbc -> ...)` and `VardeCommitHooks.jdbcTemplate(jdbc -> ...)`, which use that connection.
- The bean `VardeCommitTransaction`. With `commitTx.bind(() -> orderRepository.markPaid(...))`, existing Spring JDBC and Spring
  Data JDBC beans write in Varde's transaction without a second connection from the pool. What they register with
  `TransactionSynchronization`, such as `@TransactionalEventListener` methods, runs when that transaction ends. If they mark it as
  rollback-only, the attempt fails.

### Spring Data JPA and Hibernate

**Pushing from a JPA `@Transactional` method works out of the box.** When JPA and Varde share the same `DataSource`,
`SpringTransactionBinding` joins the JDBC connection that `JpaTransactionManager` has bound to the transaction, so your
entity writes and `varde.push(...)` commit or roll back together:

```java
@Transactional
public Order placeOrder(OrderRequest request) {
    Order order = orderRepository.save(Order.from(request));
    varde.push(Topics.ORDERS, order.id().toString(), new OrderPlaced(order.id()));
    return order;
}
```

**Do not call JPA repositories inside `task.onCommit(...)` or `VardeCommitTransaction.bind(...)`.**
`VardeCommitTransaction.bind(...)` binds Varde's completion `Connection` into Spring's `TransactionSynchronizationManager`
as a JDBC `ConnectionHolder`, which `JdbcClient`, `JdbcTemplate`, and Spring Data JDBC pick up directly. Hibernate and
Spring Data JPA repositories instead operate through an `EntityManager` (`EntityManagerHolder` managed by
`JpaTransactionManager`), which cannot join a raw JDBC `ConnectionHolder` and would open a separate connection and
transaction outside Varde's completion transaction.

To prevent silent split-brain writes, `VardeCommitTransaction.bind(...)` fails fast with an `IllegalStateException` if an
`EntityManagerHolder` is bound while Varde owns the completion transaction, rolling back the attempt. (When a Spring
`@Transactional` transaction is already active — for example when calling [`saveCursor`](#long-tasks) inside a
`@Transactional` method — the active JPA transaction owns the connection and `bind(...)` passes through.)

When a handler needs to update JPA-managed tables, [finish the task in the JPA transaction](#finish-in-your-own-transaction)
instead. Or write with plain SQL in `onCommit`:

```java
@Override
public Decision handle(Task<OrderPlaced> task) {
    String chargeId = payments.charge(task.payload(), task.idempotencyKey());
    task.onCommit(commitTx.bind(() -> jdbcClient
        .sql("UPDATE orders SET status = 'PAID', charge_id = :chargeId WHERE id = :id")
        .param("chargeId", chargeId)
        .param("id", task.payload().orderId())
        .update()));
    return Decision.success();
}
```

### Finish in your own transaction

`task.complete()` finishes the task in the transaction that is open, such as that of a `@Transactional` method. So the task is
done exactly if that transaction commits, and what your repositories write there happens once, with JPA too:

```java
@Override
public Decision handle(Task<OrderPlaced> task) {
    String chargeId = payments.charge(task.payload(), task.idempotencyKey()); // no connection is held here
    orderService.markPaid(task, chargeId);
    return Decision.success();
}

@Transactional // in OrderService
public void markPaid(Task<OrderPlaced> task, String chargeId) {
    orderRepository.findById(task.payload().orderId()).orElseThrow().markPaid(chargeId);
    varde.push(Topics.SHIPMENTS, task.identifier(), new Ship(task.payload().orderId()));
    task.complete(); // last
}
```

- **Call it last,** once the other threads of the handler are done. It runs the `task.onCommit` hooks and pushes the follow-up
  tasks in the same transaction. After it, the task can stage and save nothing more. It locks the task's row, so end the
  transaction soon.
- **Once the transaction has committed, the task is done**, whatever the handler does then. If it throws, Varde only logs that.
- **If the transaction rolls back, the task is not done.** The handler can try again, or return another decision. If it returns
  `success()` all the same, the attempt has failed, since its writes are gone. The same goes for a transaction that commits, but
  went back to a savepoint from before the call, as a nested transaction (`PROPAGATION_NESTED`) does when it rolls back.
- **An attempt that has lost its task gets an exception**, which rolls your transaction back. Don't catch it.
- **Without a transaction to join, it throws.** Spring's is found by itself. Elsewhere, set a `TransactionBinding` on the builder,
  or use `task.onCommit`.
- Each task is one more round trip, while tasks that return `success()` share theirs. So prefer `task.onCommit` where plain SQL
  will do and many small tasks finish at once.
- A batch handler can call it for each of its tasks. A topic with a [`ClaimContext`](pipelines.md#batch-contexts) refuses it.

In a unit test, `TestTask` needs no transaction, and `isCompleted()` tells whether the handler called it.

## Batches

A batch groups tasks and pushes one `onComplete` task once all of them have finished, however each one ended. Open it,
add tasks in as many pushes and transactions as you like, then seal it:

```java
long batch = varde.batches().create("import-2026-12")
    .onComplete(Topics.IMPORT_DONE, "import-2026-12", new ImportDone(fileId))
    .open();
for (List<TaskDraft<Row>> chunk : chunks) {
    varde.pushAll(chunk.stream().map(d -> d.toBuilder().batch(batch).build()).toList());
}
varde.batches().seal(batch);
```

`varde.batches().pushAll(name, drafts, onComplete)` does all three in one transaction. `varde.on(conn).batches()` works
in your transaction, and inside a `TransactionBinding` transaction `varde.batches()` joins it.

The `onComplete` task is pushed exactly once, in the transaction that finishes the last member, or in the seal when no
member is pending. An empty batch completes when it is sealed. Its handler reads how the members ended:

```java
@Override
public Decision handle(Task<ImportDone> task) {
    BatchSummary summary = task.batchSummary(); // total, succeeded, deadLettered, cancelled, filtered, expired
    return summary.allSucceeded() ? Decision.success()
        : Decision.deadLetter("import incomplete: " + summary);
}
```

- A member counts once it is finished: succeeded, filtered, cancelled, expired or dead-lettered. Retries, `later` and
  suspended members keep the batch waiting.
- Follow-ups that a member pushes from its handler join its batch (`task.batchId()`), even after the seal, and are
  counted before the member that pushed them, so the batch cannot complete early. Other pushes into a sealed batch fail.
- Reviving a dead letter of a batch that has not completed takes it back into the batch. After the batch completed it
  runs on its own.
- Members are plain appends: a draft with `batch(id)` cannot use `dedupKey`, `COALESCE`, `REPLACE` or `REPLACE_WAITING`.
  The `onComplete` draft cannot be delayed, prioritised, suspended or deduplicated.
- `varde.batches().cancel(id)` stops a batch that has not completed: waiting members are cancelled, running ones are asked
  to stop, and `onComplete` never runs.
- `get(id)` returns a `BatchInfo` with its state (`OPEN`, `SEALED`, `COMPLETED`, `CANCELLED`), counts and optional `key()`.
  Maintenance deletes finished batches after `Varde.Builder.batchRetention(...)` (30 days by default, `varde.batch-retention`).
- **External keys.** Call `.key("import:customer-42")` on `create(...)` to attach a caller-supplied key that is unique
  among active (`OPEN` or `SEALED`) batches:
  - `.open()` throws `IllegalStateException` if an active batch already holds that key.
  - `.openOrGet()` idempotently creates the batch or returns the `batchId` of the existing active batch holding that key,
    safe under concurrent callers (keeping the existing batch's `name` and `onComplete`).
  - `findByKey(key)` returns the active batch for `key` (or empty), and `cancelByKey(key)` cancels it with the same
    semantics as `cancel(id)` (also available on `BatchAdmin` and `/varde/admin/batches/by-key/{key}`).
  - Once a keyed batch completes or is cancelled, the key is released and may be reused for a new batch while the finished
    row keeps its `key()` for `get(id)` and `list(...)`.

Tasks that are not in a batch never touch the batch table. [`examples/import`](../examples/import) imports a file this way.

## Decisions

| Decision | Effect |
|---|---|
| `success()`, `success(detail)` | Done; `detail` is stored if succeeded outcomes are kept |
| `filtered(reason)` | Done without doing the work; commit hooks don't run |
| `retry(cause)`, `retryAfter(delay, cause)` | Try again with backoff, or after `delay`. Throwing does the same as `retry` |
| `retryUncounted(cause)` | Try again without using up an attempt |
| `later(delay)` | Not now; run again after `delay` |
| `waitFor(signal, timeout)` | [Wait for a signal](#wait-for-a-signal), and run again when it comes or when the timeout has passed |
| `deadLetter(cause)` | Give up at once |
| `suspend(reason)` | Park until an operator resumes it |
| `cancelled()` | Finish as cancelled |

`RetryPolicy.standard()` makes 5 attempts, starting at 1 second and doubling up to 5 minutes with 20% jitter. Change it
with `attempts(n)`, `giveUpAfter(duration)`, `forever()`, `withBackoff(...)`, `deadLetterAt(ValidationException.class)`
and `notCounting(ConnectException.class)`. Even with `attempts(n)` above 100, `giveUpAfter(...)`, or `forever()`, a
task whose node crashes repeatedly without making progress (`saveCursor`/`once`) is dead-lettered after at most 100
lease requeues so a poison task cannot crash-loop the cluster indefinitely.

**Payloads that can't be read.** During a rolling deploy, an old node may claim a task whose payload only the new version can
read. In the first hour after its push, such a task is put back without using up an attempt, for as long as it has waited,
but at most a minute, so that a newer node gets it. After that, it fails with an `UnreadablePayloadException` like any other
task, by the topic's retry policy. To give up on such tasks at once instead, use
`RetryPolicy.standard().deadLetterAt(UnreadablePayloadException.class)`.

Delivery is at least once. Send `task.idempotencyKey()` to external systems: it stays the same when a task is retried, and
when a dead letter is revived. A replayed task has a new one, and so has one that is revived with another payload.

### Timeouts and progress

`executionTimeout(Duration.ofMinutes(2))` (`varde.topics.<name>.execution-timeout`) caps how long one handler execution may
run. Past it, the handler's virtual thread is interrupted and the attempt fails with a `TaskTimeoutException`, which the
topic's retry policy treats like any other failure: the task is tried again, or becomes a dead letter once its attempts are
used up. Unlike `batchDeadline`, a handler can't extend it with `task.extendDeadline(...)`. To give up on a task that times
out at once, use `RetryPolicy.standard().deadLetterAt(TaskTimeoutException.class)`. A handler that ignores the interrupt
runs on until it returns, so pass it on to the calls that wait: most blocking calls in the JDK end with an
`InterruptedException`.

A handler that runs long can say how far it has come:

```java
for (int i = 0; i < rows.size(); i++) {
    write(rows.get(i));
    task.reportProgress(100 * (i + 1) / rows.size(), "row " + (i + 1) + " of " + rows.size());
}
```

The latest report of each task is kept in memory, and the node sends those of all its running tasks with its next
heartbeat, in one row of `varde.node`. So it is cheap enough to call in a loop, and writes nothing to the database per call or
per task. `VardeAdmin` (`activeTasks`, `queuedTasks`), `/varde/admin/topics/{topic}/active` and the dashboard's running
tasks show it: at once on the node that runs the task, a heartbeat later on the others. It is gone when the attempt ends.

### Long tasks

A task that runs for minutes or hours should not have to start over after a failure, a deploy or a crash. Work in chunks, and
save how far it has come after each one:

```java
@Override
public Decision handle(Task<ImportFile> task) {
    long last = task.cursor() != null ? Long.parseLong(task.cursor()) : 0; // null in the first attempt
    while (true) {
        List<Row> rows = readRowsAfter(last, 500);
        if (rows.isEmpty()) {
            return Decision.success();
        }
        task.onCommit(conn -> insertAll(conn, rows));
        last = rows.getLast().id();
        task.saveCursor(Long.toString(last));         // commits the rows and the cursor together
        task.extendDeadline(Duration.ofMinutes(5));   // or batchDeadline interrupts it after 30 minutes
        if (task.isShuttingDown()) {
            return Decision.later(Duration.ZERO);     // another node goes on from the cursor
        }
    }
}
```

- **`saveCursor` commits everything the task has staged so far** in one transaction with the cursor: the `task.onCommit` hooks
  and the follow-up tasks. So each chunk is written once, however the attempt ends. What is staged later waits for the next
  call, or for the task's success. An attempt that has lost its task gets an exception and writes nothing.
- **With Spring**, or another `TransactionBinding`, call it inside your transaction instead: the cursor is then saved with
  whatever your repositories write there. If the transaction rolls back, or goes back to an earlier savepoint, the hooks and
  follow-up tasks wait again for the next call or the task's success. Leave savepoints to Spring: Varde doesn't hear of one that
  you go back to on the JDBC connection itself. The hooks and follow-up tasks saved since are then lost, and a task that
  `task.complete()` had finished counts as completed but stays in the queue as running, until its node stops at the latest.
- **`task.isShuttingDown()`** is true from when the node begins to shut down, so the handler can stop between two chunks. It has
  `shutdownDrainTimeout` for that. `later(Duration.ZERO)` uses up no attempt.
- The cursor is any short text. Each call is a transaction that updates the task's row, so save every second or so, not for every row.
- A revived dead letter goes on from its cursor, unless you revive it with another payload. A replayed task starts over.
- For calls to other systems, add the cursor to `task.idempotencyKey()`, since that is the same for all chunks.
- Failures still add up over the whole task. If it may meet many outages on its way, leave those out with
  `RetryPolicy.notCounting(...)`.

In a unit test, `TestTask` has `withCursor(...)`, `savedCursor()` and `requestShutdown()`. For work that is made of different
steps rather than many rows, use [steps that run once](#steps-that-run-once) or [follow-up tasks](#follow-up-tasks).

### Steps that run once

A handler that calls two or three other systems should not call the first one again because the last one failed. Give each call
a name, and its result is saved with the task:

```java
String charge = task.once("charge", String.class, () -> payments.charge(order, task.idempotencyKey() + ":charge"));
String label = task.once("label", String.class, () -> shipping.label(order, charge));
task.once("mail", () -> mail.sendReceipt(order, label));
```

The next attempt gets the saved results instead of running these steps again, after a failure, a crash or a revive.

- **If the node dies between the call and the save, the step runs again.** So still send an idempotency key.
- Each step costs one more round trip. No connection is held while its code runs. If you call `once` inside a `@Transactional`
  method, the result is saved when that commits, and forgotten if it rolls back.
- Hooks and follow-up tasks are not saved with a step, as they are with [`saveCursor`](#long-tasks). They wait for the task's success.
- Results go through your `PayloadCodecs`. 32 steps and 64 KB of results are the most a task can have, so return an id and not
  a document.
- A replayed task starts without results, and so does one that is revived with another payload. If you change the type of a
  result, change the step's name too.

For more steps than this, or to wait between them, let each step be a task that pushes the next one. If a step fails for
good, its handler can undo what came before, in `task.onCommit` or with a task of its own. [`examples/shop`](../examples/shop)
gives the piece back that way when a card is declined.

### Wait for a signal

A task can wait for something that happens outside it: a payment, an approval, a file. `Decision.waitFor` puts it aside, and
`varde.signal` gets it going again:

```java
static final SignalRef<Payment> PAID = SignalRef.of(Topics.ORDERS, "paid", Payment.class);

@Override
public void configure(TopicOptions.Builder options) {
    options.replaceable(true); // lets signals find the task by its identifier
}

@Override
public Decision handle(Task<OrderPlaced> task) {
    return switch (task.signal(PAID)) {
        case Signal.NotYet<Payment> _ -> {
            task.once("ask", String.class, () -> payments.ask(task.payload(), task.idempotencyKey()));
            yield Decision.waitFor(PAID, Duration.ofDays(3));
        }
        case Signal.Received<Payment>(var payment) -> Decision.next(Topics.SHIPMENTS, new Ship(payment.orderId()));
        case Signal.TimedOut<Payment> _ -> Decision.next(Topics.CANCELLATIONS, new Cancel(task.identifier()));
    };
}
```

```java
@Transactional // where the payment provider calls back
public void paid(Payment payment) {
    payments.save(payment);
    if (varde.signal(PAID, payment.orderId(), payment) == 0) {
        throw new NoSuchOrder(payment.orderId()); // no order waits, or the payment came too late
    }
}
```

Nothing runs while a task waits, on any node, so it may take months.

- **The handler runs from the top** each time, and `task.signal` tells what has happened. Do what must happen only once in
  [`task.once`](#steps-that-run-once).
- **The signal joins your transaction**, like a push. With `varde.on(connection)`, call `afterCommit()` as you do for pushes.
- **It may come before the task waits**, even before its first attempt. The task keeps it, and doesn't wait then.
- **Either the signal or the timeout wins, for good.** A task that has timed out sees `TimedOut` in later attempts too, and
  `varde.signal` returns 0. It also does so when no unfinished task has the identifier. A signal reaches all that have it.
- **A task can wait for one signal after another.** It still sees the earlier ones. To get several of one name, wait for it again
  after each. But a task keeps only the latest value of a name, so if two come at once, it sees one of them. Read what matters
  from your own tables.
- **On a `SINGULAR` topic, a waiting task holds back its key**, as one that waits for a retry does.
- The value can take 48 kB. `varde.signal` locks the tasks until your transaction ends, so end it soon.
- `VardeAdmin.explain` and the dashboard tell what a task waits for. `runNow` wakes it without a signal, `cancel` ends it, and a
  push with `replace` puts a new one in its place.

In tests, `tester.drain(...)` stops at tasks that wait for a signal. Signal them, or let the timeout pass with
`tester.advanceClock(...)`. Without a database, `TestTask` has `withSignal(...)` and `withTimedOut(...)`, and
`assertThat(decision).isWaitingFor(PAID)` checks what the handler returned.
[`examples/plain-java`](../examples/plain-java) has a trial that ends when the customer pays, or after two weeks.

### Several threads in one handler

`TopicScope.capture()` gives other threads what belongs to the task: the scope that makes `varde.push(...)` a
[follow-up](#follow-up-tasks), the logging context (MDC), and the current trace.

```java
TopicScope.Context context = TopicScope.capture();
try (var threads = Executors.newThreadPerTaskExecutor(context.threadFactory(Thread.ofVirtual().factory()))) {
    threads.submit(() -> stock.reserve(task.payload()));
    threads.submit(() -> varde.push(Topics.RECEIPTS, task.identifier(), receipt)); // commits with the task
}
```

With a `StructuredTaskScope`, pass the same factory to `withThreadFactory`. For a pool that others use too, wrap each piece of
work with `context.wrap(...)` instead.

Wait for the threads before the handler returns. After that, `push` and `onCommit` throw `IllegalStateException` in them, since
nobody would commit it any more.

### Shutdowns and outages

A node that shuts down claims nothing more and gives its handlers `shutdownDrainTimeout` (30 seconds) to finish. Then it
interrupts those that still run. If such a handler fails, by an exception or by returning a counted `retry`, the attempt doesn't
count and the task is ready for another node at once. A handler that finishes in the next 2 seconds is committed as usual.
A long handler can see the shutdown coming with `task.isShuttingDown()` and [go on elsewhere](#long-tasks).

If the database is out of reach when a handler finishes, the node keeps the result and commits it when the database is back.
It gives up when it loses its lease, or after `nodeLease` (30 seconds), and then the task runs again. `task.onCommit` hooks may
be called more than once meanwhile, but their writes are committed once.

### Breakpoints

A breakpoint usually stops every thread, so the heartbeats too. With the usual lease, the node would lose the task that you are
looking at: its handler is interrupted when you go on, and the task starts over. So a node that is being debugged keeps its tasks
for five minutes without a heartbeat, and its handlers have a `batchDeadline` of a day. It logs a line that says so. A `nodeLease`,
a deadline or an `executionTimeout` that you have set yourself still applies.

- **It counts as being debugged** if a debugger started the JVM, as an IDE does, or if the JVM waited for one (`suspend=y`). With
  Spring Boot DevTools, an open debug port is enough. In production it isn't: a node that crashed there would hold its tasks for
  all five minutes.
- **If you stop the program at a breakpoint**, the task waits until its lease has ended, for up to five minutes.
- **If you look at it for longer than that**, set a longer `nodeLease` (`varde.node-lease=1h`).
- **Other nodes** don't take the task over while you are looking at it. They go on with the rest.

`varde.debugging`, or `Varde.Builder.debugging(...)`, turns this off with `false`, and on with `true` for a JVM that isn't
recognized.

## Options

| Option | Default | Meaning |
|---|---|---|
| `ordering` | `FIFO` | `SINGULAR` runs one task per identifier at a time, in order; `FAIR` shares workers fairly between keys |
| `laneBlocking` | `NONE` | For `SINGULAR` topics: `ON_DEAD_LETTER` or `ON_DEAD_LETTER_AND_SUSPENDED` holds later tasks for a key while an earlier one is dead-lettered (or suspended) |
| `maxConcurrencyPerKey` | unset | For `FAIR` topics: the most tasks of one key that run at once, across all nodes |
| `concurrency` | 16 | Handlers running at once on a node (batches, for batch handlers and pipelines) |
| `batchSize` | 10 | Most tasks one claim takes; never more than `concurrency` for a `TopicHandler` |
| `batchWait` | 0 | How long a task may wait for others, so that one call to the database handles more; see below |
| `batchDeadline` | 30 min | A handler is interrupted after this; extend with `task.extendDeadline(...)` |
| `executionTimeout` | unset | A hard limit on one handler execution, which `extendDeadline` can't move past; see below |
| `retryPolicy` | `standard()` | See above |
| `retention` | see below | How long finished tasks are kept |
| `pollInterval` | 250 ms | How often to look for tasks while the node's `LISTEN` connection is down. One statement looks for all idle topics that are due |
| `listeningPollInterval` | 15 s | The same while it is up, as a safety net |
| `synchronousCommit` | engine's | `false` trades the flush on commit for throughput; see below |
| `startPaused` | `false` | Create the topic paused |
| `settingsVersion` | 0 | See below |

Tasks claimed together run in parallel, and a slow one does not hold back the others or the next claim. Topics with a
[`ClaimContext`](pipelines.md#batch-contexts) are the exception: there, the whole batch commits together.

**Choosing `concurrency`.** It applies to each topic on each node, so two nodes make up to 32 calls at once by default.
A handler that waits on another service gets through about as many more tasks as you raise it by. One that uses the
database is limited by the connection pool: past about 16 on a pool of 10, throughput grows little while waits for a
connection get longer, also for the rest of the application. Lower it for a service that can't take the calls, or for
topics that share a small pool with web requests. A larger `batchSize` hardly helps a `TopicHandler`. For a batch handler
or pipeline it is the setting to raise, but a batch handler that throws has its whole batch retried.

**Tasks that can wait.** By default a node looks for a task as soon as it is pushed, so when they come one by one, each costs the
database a wake-up, a claim and a commit of its own. If a topic's tasks can wait for a moment, let them gather:

```java
.topic(Topics.THUMBNAILS, opts -> opts.batchWait(Duration.ofSeconds(1)), thumbnails)
```

- A node that pushes a task tells the others once it has `batchSize` of them, or after this time. Whoever claims takes all that are
  ready, so most wait for less. If the node is killed before it told anyone, they wait for the next poll, `listeningPollInterval`.
- A task that has finished waits as long for the others of its claim, and they are committed together. If the node is killed
  meanwhile it runs again, and on a `SINGULAR` topic the next task of its key waits too. A node with more to claim doesn't wait.
- It needs no setting on a node that only pushes, as long as that node has the topic's handler too, as a
  [producer-only](operations.md#producers-and-worker-pools) one does. A node without it tells the others at once.
- A task with a `priority` above 0 is told of at once, together with those that wait, and committed as soon as it has finished. So
  don't give one to tasks that can wait: if all have it, you save nothing.
- Delayed tasks and retries start when they are due, and don't gather first.

It can [halve what the tasks cost Postgres](operations.md#what-it-costs-on-kubernetes-and-azure). If you have several tasks to push at once,
`pushAll` does so without a wait.

Under Spring you can let every topic wait and exempt those that can't:

```yaml
varde:
  defaults:
    batch-wait: 2s
  topics:
    payments:
      batch-wait: 0s
```

**A limit for all nodes together.** Use a `FAIR` topic, push all its tasks with the same `fairnessKey`, and set
`maxConcurrencyPerKey`. For calls per second rather than at once, use a
[rate limit](#rate-limits-varde-ratelimit).

`concurrency` can be [changed while nodes run](operations.md#change-the-concurrency).

**Ordering details.** In a `SINGULAR` topic a task waiting to retry keeps its place in line, and a delayed task that
never ran does not block others. By default (`LaneBlocking.NONE`), a dead letter or suspended task leaves the line so
later tasks for that key proceed. Set `laneBlocking(LaneBlocking.ON_DEAD_LETTER)` to hold later tasks for a key while it
has a dead letter, or `LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED` to hold them on suspended tasks too; a blocked key
resumes once its blocking tasks are revived, discarded, resumed, cancelled, or cleared by `replace`. Push order is task
id order: if two open transactions push for one key, the later push can commit and run first. The
[`Ordering`](../varde-core/src/main/java/io/github/khopland/varde/Ordering.java) Javadoc has the full contract.

**What is flushed.** With `synchronousCommit`, a push and a finished task are on disk before the call or the round trip
returns, so a Postgres crash loses neither. A claim alone is not waited for on `FIFO` topics, or on `FAIR` ones without
`maxConcurrencyPerKey`: if Postgres crashes within a fraction of a second after it, the task may start a second time
while the first run is still going. The second run then counts, and the first one's commit is refused. `SINGULAR`
topics and `maxConcurrencyPerKey` promise more, so their claims are flushed.

**Changing stored settings.** Ordering, `laneBlocking`, `maxConcurrencyPerKey`, retry policy, retention and
`replaceable` are stored in `varde.topic`. Bump `settingsVersion`
when you change them: newer nodes then upgrade the row, and older nodes restarting during a rolling deploy leave it alone
and report `DEGRADED` in `health()`. Two nodes that disagree at the same version fail at startup, and the error names the
settings that differ. Changing the ordering moves the topic's queued tasks to the new ordering's lanes in the upgrading
node's transaction (one `UPDATE` over every task of the topic, so expect it to take a while on a large backlog), and
follow-up housekeeping sweeps realign any late pushes in bounded `SKIP LOCKED` batches for the next 15 minutes.

### Fair ordering

On a `FIFO` topic, one tenant that pushes 50,000 tasks makes everyone else wait behind them. `Ordering.FAIR` shares the
workers between fairness keys instead: each claim looks at the next keys in turn and serves those with the fewest running
tasks first, so a key with one task waiting soon runs, however long another key's backlog is.

```java
TopicHandler.of(
    Topics.REPORTS,
    opts -> opts
        .ordering(Ordering.FAIR)
        .maxConcurrencyPerKey(2)  // optional: at most 2 tasks per tenant at once, across all nodes
        .concurrency(16),
    task -> reports.render(task.payload()));

varde.draft(Topics.REPORTS, "report-981", request)
    .fairnessKey("tenant-7")      // optional: defaults to the identifier
    .push();
```

A task's fairness key is its identifier unless the draft sets `fairnessKey`, which lets many identifiers share one turn,
such as all of a tenant's reports. The key stays with the task when it is retried, revived or replayed. Without
`maxConcurrencyPerKey` a key may take every free worker while no other key has work; with it, a key's further tasks
wait for one of its running tasks to finish, and the other keys use the free workers. Within a key, tasks start in
priority order, then push order, but several may run at once and finish in any order. For strictly one task per key in
order, use `SINGULAR`. [`examples/fair-queue`](../examples/fair-queue) lets you see the difference.

`FAIR` and `SINGULAR` topics visit their waiting keys in key order, each claim going on where the last one ended, and
serve keys of tasks with a `priority` above 0 first. A claim does one index lookup per key it visits, however long the
key's backlog is, and tasks that wait behind a running task of their key cost nothing until it finishes.

## Retention

By default succeeded tasks leave no row, which keeps the common path cheap. Filtered, cancelled, expired and discarded
tasks are kept for 7 days with their payload, so they can be replayed. Dead letters stay until someone revives or discards
them. Change this per topic, or for every topic with `Varde.Builder.defaultRetention(...)`, in whole days:

```java
options.retention(Retention.defaults()
    .withSucceeded(Duration.ofDays(14))
    .withDeadLetters(Duration.ofDays(90)));
```

To clean up application side tables keyed by `task_id` in the same transaction as Varde's retention purge, register a
`RetentionPurgeCallback` (globally or per topic via `Varde.Builder.retentionPurgeCallback(...)`, or as a Spring bean):

```java
builder.retentionPurgeCallback(Topics.ORDERS, (conn, batch) -> {
    try (PreparedStatement ps = conn.prepareStatement("DELETE FROM order_audit WHERE task_id = ANY(?)")) {
        ps.setArray(1, conn.createArrayOf("bigint", batch.taskIds().toArray(Long[]::new)));
        ps.executeUpdate();
    }
});
```

Callbacks run only for non-empty batches of deleted `OUTCOME` or `DEAD_LETTER` rows. Throwing an exception rolls back
the whole purge batch (both Varde's deletes and any callback writes) so Varde retries on the next maintenance cycle.

## Recurring schedules (`varde-recurring`)

Declare schedules as beans. They live in `varde.schedule`, and one node fires each of them:

```java
@Bean
RecurringSchedule<String> nightlyDigest() {
    return RecurringSchedule.cron("nightly-digest", Topics.DIGEST, "digest", "send",
        "0 3 * * *", ZoneId.of("Europe/Oslo"));
}
```

With Spring, `@VardeScheduled` runs a method of a bean on a schedule, once per time in the whole cluster:

```java
@VardeScheduled(cron = "0 7 * * 1-5", zone = "Europe/Oslo")
void sendDailyDigest() { ... }

@VardeScheduled(name = "refresh-rates", fixedRate = "${rates.refresh:15m}")
void refreshRates() { ... }
```

Each such method has a topic `scheduled.<name>` of its own, with the default options and retries. The name is by default
the bean's class and the method, such as `report-service.send-daily-digest`; give one that stays put with `name`, since
a new name starts a new schedule. The method takes nothing or the `Task`.

`RecurringSchedule.fixedRate(...)` takes a `Duration` instead. Cron expressions have five fields, with optional month
and day names (`0 7 * * MON-FRI`) and nicknames such as `@hourly`, `@daily` and `@weekly`. A time skipped by a
daylight-saving change fires once after the change. When clocks go back, a time in the repeated hour fires once, such as
`30 2 * * *`, but an expression whose minute or hour starts with `*`, such as `*/10 * * * *`, fires in both hours. Schedules coalesce: if the previous
task is still waiting, the new one merges into it. A schedule that was paused skips the times it missed and fires at its
next regular one after it is resumed. Without Spring, create a `VardeScheduler`.

`task.scheduledFor()` is the time that a task is for, which a report for a certain day should go by instead of the clock:

```java
Instant due = task.scheduledFor(); // 03:00, also when the task runs at 03:07, or is retried or revived the day after
LocalDate day = due.atZone(ZoneId.of("Europe/Oslo")).toLocalDate().minusDays(1);
```

When one task makes up for times that were missed, it is the first of them. When a schedule fires while its last task is
still waiting, the task that they merge into is for the later time. It is null for a task that no schedule pushed.

**Run now** in the [dashboard](operations.md#dashboard-varde-ui) and `VardeScheduler.triggerNow(name)` push a schedule's task at
once, also while the schedule is paused. Its next time stays as it is, and the task is for the time it was pushed.

### Dynamic and per-tenant schedules

`RecurringSchedule` and `@VardeScheduled` are for application-level schedules declared in code. When users or tenants
configure their own cron expressions and time zones at runtime, keep each tenant's configuration (`cron`, `zone`,
`enabled`) in your own table and drive it with a self-rescheduling `Ordering.SINGULAR` topic with `replaceable(true)`:

```java
static final TopicRef<Void> TENANT_REPORT = TopicRef.keyOnly("tenant-report");

@Bean
VardeConfigurer tenantReportTopic(TenantSchedules schedules, ReportService reports) {
    return varde -> varde.topic(
        TENANT_REPORT,
        opts -> opts.ordering(Ordering.SINGULAR).replaceable(true),
        task -> {
            String tenantId = task.identifier();
            reports.sendFor(tenantId);
            task.onCommit(conn -> schedules.findEnabled(conn, tenantId).ifPresent(cfg -> {
                Instant nextRun = CronExpression.parse(cfg.cron()).nextAfter(Instant.now(), cfg.zone());
                task.push(TaskDraft.builder(TENANT_REPORT, tenantId)
                    .replace()
                    .runAt(nextRun)
                    .build());
            }));
            return Decision.success();
        });
}
```

When a tenant creates, updates or disables their schedule, update the waiting task in the same `@Transactional` write:

```java
@Transactional
public void saveSchedule(String tenantId, String cron, ZoneId zone, boolean enabled) {
    CronExpression parsed = CronExpression.parse(cron); // validates before saving
    schedules.upsert(tenantId, cron, zone.getId(), enabled);
    if (!enabled) {
        varde.cancelPending(TENANT_REPORT, tenantId);
        return;
    }
    Instant nextRun = parsed.nextAfter(Instant.now(), zone);
    varde.push(TaskDraft.builder(TENANT_REPORT, tenantId)
        .replace()
        .runAt(nextRun)
        .build());
}
```

- **Same cron engine.** `CronExpression` from `varde-recurring` exposes `parse(String)`, `nextAfter(Instant, ZoneId)` and
  `nextAfter(ZonedDateTime)` with the same five-field Vixie syntax and DST handling as `VardeScheduler`.
- **Atomic updates and cancellation.** Because the topic has `replaceable(true)`, `.replace()` cancels the previous
  waiting firing (and any dead letter) and inserts the new one in your transaction, and `varde.cancelPending(...)` uses an
  index instead of scanning the queue.
- **No overlapping runs or duplicates.** `Ordering.SINGULAR` keeps at most one firing per tenant running at a time.
  Reading the latest config in `task.onCommit(...)` stops the chain if the tenant disabled their schedule while a run was
  in flight, and staging the next task with `.replace()` ensures a concurrent schedule edit never leaves two waiting tasks.
- **Dead letters.** If a firing exhausts retries and becomes a dead letter, the chain pauses until an operator revives it
  (which resumes the chain once it succeeds) or the tenant saves their schedule again (since `.replace()` clears the dead
  letter and schedules the next firing).

## Rate limits (`varde-ratelimit`)

A `RateLimit` works in front of the claim, so tasks it holds back stay queued. Register it as a bean or with
`Varde.Builder.extension(...)`.

```java
RateLimit.builder(100, Duration.ofSeconds(1)).burst(20).topics(Topics.EMAILS).build();
```

A `RateLimit` keeps its token buckets in Postgres (`varde.rate_limit_bucket`), so all nodes together share one rate and
burst. Nodes that don't run a topic take nothing from its bucket. Each claim costs an extra statement or two, which don't
wait for the disk: if Postgres crashes, a few tokens may be spent twice. Options:

- `.name("partner-api").shared()` puts several topics on one bucket (a shared limit needs a name so another shared limit
  doesn't use the same bucket).
- `.syncFromDatabase()` picks up limits that an operator sets with `RateLimitAdmin.of(varde).set(...)`, on every node within
  one sync interval. A worker the old limit held back waits at most that long before it looks again. A `.shared()` limit is
  set by its own name, `set("partner-api", ...)`. No topic with a limit of its own may have the same name.
- `limit.update(...)` changes the rate on the node you call it on.

A worker without tokens sleeps until the next one is due. With more than 20 a second it sleeps for about 50 ms instead, and
claims the few that came meanwhile together.

It applies to every topic the node processes unless you narrow it with `.topics(Topics.EMAILS, ...)`,
`.topicNames("name", ...)` or `.appliesTo((topic, options) -> ...)`.

For something else that should hold back claims, such as a circuit breaker, implement `TopicExtension` and test it with
`ExtensionHarness` from `varde-junit`. See [extensions](extensions.md).
