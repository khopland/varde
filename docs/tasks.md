# Tasks

A **topic** is a named queue. A **task** is one row in it, with an identifier (your business key), a payload and
optional headers. A **handler** runs a topic's tasks and returns a **decision**.

Two more guides go on from here: [long tasks, steps and signals](long-tasks.md), with timeouts and shutdowns, and
[schedules and rate limits](schedules.md).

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
costs each of its pushes an index entry, so topics that never replace don't pay for it. [Signals](long-tasks.md#wait-for-a-signal) need it too. `replace` also clears any dead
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
`SpringTransactionBinding.watch(transactionManager)` once, or such a push may be lost. If a transaction of another manager runs
inside the one on Varde's database, what Varde does there still commits or rolls back with the outer one. Without Spring, use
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
that one succeeds. A retry, dead letter or lost claim leaves no orphans. ([`saveCursor`](long-tasks.md#long-tasks) inserts them earlier.)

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
`@Transactional` transaction is already active — for example when calling [`saveCursor`](long-tasks.md#long-tasks) inside a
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
| `waitFor(signal, timeout)` | [Wait for a signal](long-tasks.md#wait-for-a-signal), and run again when it comes or when the timeout has passed |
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

### When a task fails for good

A dead letter waits for a person. What the application has to do itself, such as giving a reserved piece back, belongs in a
follow-up task. `onDeadLetter` names the topic that gets it:

```java
public static final TopicRef<Order> CHECKOUT = TopicRef.of("checkout", Order.class);
public static final TopicRef<Order> CHECKOUT_FAILED = TopicRef.of("checkout-failed", Order.class);

.topic(CHECKOUT, opts -> opts.onDeadLetter(CHECKOUT_FAILED), checkout)
.topic(CHECKOUT_FAILED, task -> {
    task.onCommit(conn -> giveBack(conn, task.payload()));
    return Decision.success();
})
```

- **It is pushed once for each dead letter, in the transaction that makes it one**, whatever the reason: the attempts are used up,
  the handler returned `deadLetter`, the payload can't be read, or the nodes that ran it kept dying. A handler can't see to
  the last two itself, and its commit hooks and follow-up tasks only count if it succeeds.
- **It has what the dead letter had:** identifier, payload, headers and fairness key. `task.parentId()` is the id of the dead
  letter, for `admin.attemptErrors(...)` or a link to the dashboard. The topic needs the same payload type, or none
  (`TopicRef.keyOnly(...)`), and a codec that reads what the first topic writes.
- **The dead letter stays**, and someone may revive it after the follow-up has undone its work. So let the handler check first
  whether its work is still wanted. If it fails for good again, it gets another follow-up.
- **A batch doesn't wait for it.** It counts the dead letter as finished.
- A [stored setting](#options): raise `settingsVersion` when you change it. Dead letters from before get no follow-up, nor do those
  that a node of Varde 0.4 makes during the upgrade.

For a task that is no longer wanted, rather than failed, return `filtered(reason)`. [`examples/shop`](../examples/shop) uses
`onDeadLetter` for orders that could not be charged.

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
| `executionTimeout` | unset | A hard limit on one handler execution, which `extendDeadline` can't move past; see [timeouts](long-tasks.md#timeouts-and-progress) |
| `retryPolicy` | `standard()` | See above |
| `onDeadLetter` | unset | The topic that gets a follow-up task for each dead letter; see [when a task fails for good](#when-a-task-fails-for-good) |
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

It can [halve what the tasks cost Postgres](database.md#what-it-costs-on-kubernetes-and-azure). If you have several tasks to push at once,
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
[rate limit](schedules.md#rate-limits-varde-ratelimit).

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

**Changing stored settings.** Ordering, `laneBlocking`, `maxConcurrencyPerKey`, retry policy, retention, `replaceable` and
`onDeadLetter` are stored in `varde.topic`. Bump `settingsVersion` when you change them: newer nodes then upgrade the row,
and older nodes restarting during a rolling deploy leave it alone and report `DEGRADED` in `health()`. Two nodes that disagree at the same version fail at startup, and the error names the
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
