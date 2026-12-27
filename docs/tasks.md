# Tasks

A **topic** is a named queue. A **task** is one row in it, with an identifier (your business key), a payload and
optional headers. A **handler** runs a topic's tasks and returns a **decision**.

## Handlers

Implement one of these, as a Spring bean or through `Varde.Builder.handler(...)`:

| Interface | Use it for |
|---|---|
| `TopicHandler<T>` | One task at a time |
| `KeyTopicHandler` | Tasks with an identifier and no payload |
| `BatchTopicHandler<T>` | A whole claimed batch at once |
| `PipelineHandler<T>` | Named per-task and batch steps built with `Pipeline.Builder` or `Pipeline.forTopic(...)`; see [pipelines](pipelines.md) |

They are all `@FunctionalInterface`s: `configure(...)` is optional. You can also bind a `TopicSpec` interface inline with
`TopicHandler.forTopic(...)`, `KeyTopicHandler.forTopic(...)`, `BatchTopicHandler.forTopic(...)`, or
`Pipeline.forTopic(...)`, and group related handlers into one `@Bean` or `Varde.Builder.handlers(...)` call with
`TopicHandlers.of(...)`:

```java
@Bean
TopicHandlers orderHandlers(OrderService orders) {
    return TopicHandlers.of(
        TopicHandler.forTopic(PersistOrderTopic.class)
            .configure(opts -> opts.concurrency(8).batchSize(50))
            .handle(task -> orders.persist(task.payload())),
        KeyTopicHandler.forTopic(NotifyOrderTopic.class, orders::notifyKey)
    );
}
```

### Methods as handlers

With Spring, a method of a bean can be the handler of a topic — either directly by name (paired with a lightweight
`TopicRef<T>` constant for type-safe pushing) or via a `TopicSpec` interface:

```java
@Service
class Emails {
    static final TopicRef<Signup> WELCOME = TopicRef.of("welcome-email", Signup.class);

    @VardeTask(name = "welcome-email", ordering = Ordering.SINGULAR, concurrency = 4, maxAttempts = 5)
    @Transactional
    void sendWelcome(Signup signup) { ... }
}

varde.push(Emails.WELCOME, signup.userId(), signup);
```

`@VardeTask(SendWelcomeEmail.class)` with a `TopicSpec` interface works too, and `@VardeName("welcome-email")` can be
placed on the method instead of `name = "..."`. Varde never derives a topic name silently from a Java method name, so
renaming a method cannot orphan queued tasks in production.

The method takes the payload, the `Task`, both or neither, and returns nothing, which succeeds, or a `Decision`. What it
throws fails the attempt. Calls go through the bean's proxy, so `@Transactional` and other advice apply. Inline options
on `@VardeTask` (`ordering`, `laneBlocking`, `concurrency`, `clusterConcurrency`, `batchSize`, `maxConcurrencyPerKey`,
`maxAttempts`, `replaceable`, `executionTimeout`, `settingsVersion`) override `varde.defaults.*` and are themselves
overridden by `varde.topics.<name>.*`. A method that can't be a handler, such as one that takes another type than the
payload's, fails the start. For full options in code, batches and pipelines, write a handler class.
[`@VardeWorkflow`](workflows.md#workflows-as-plain-methods) does the same for a method with several steps.

**Names.** The topic's name is the class name in kebab case without its `Handler` or `Topic` suffix, so
`OrderFulfillmentHandler` is `order-fulfillment`. Postgres stores the name, so renaming the class starts a new topic
and leaves queued tasks on the old one. Put `@VardeName("...")` on anything you run in production.

**Renaming a topic.** Tell the topic its old names, and everything in it stays:

```java
@VardeName("order-fulfillment")
class OrderFulfillmentHandler implements TopicHandler<Order> {
    public void configure(TopicOptions.Builder options) {
        options.aliases("orders", "ship-orders");
    }
}
```

or `varde.topics.order-fulfillment.aliases=orders,ship-orders`. The first node that starts with it renames the topic in the
database, with its waiting and running tasks, dead letters, history and overrides. Pushes to an old name still reach it, also
from applications that don't know the new one, and older nodes go on running its tasks while you deploy.
`Task.idempotencyKey()` keeps the name that the topic had first, so the key of a task does not change.

- Have all nodes on Varde 0.4 or later before you rename a topic. Older ones don't know aliases, and one that starts makes a
  topic with the old name again.
- The database remembers aliases, also when you remove one from the code, which is why you can go back to the version before.
  Give an old name to no other topic.
- If you have already renamed the topic without an alias, there are two. Add the alias, and the tasks, dead letters and history
  of the old one move over within a minute after its last node has stopped. Until they have, newer tasks may run before them,
  also those of the same key. A task whose deduplication key is taken in the new topic comes along without the key. A paused
  topic moves once you resume it. Its empty row stays as `orders~12`, and you can delete it.
- The admin API, the dashboard and metrics only know the new name. Until older nodes have stopped, they don't follow a
  [rate limit](#rate-limits-circuit-breakers-and-priority-pools-varde-resilience) that you set while running, but the one in their code.
- Feeds and workflows have no aliases.

**Producer and consumer in different services.** Declare a shared `interface OrdersTopic extends
TopicSpec<OrderPlaced> {}` and let the handler implement `OrdersTopic, TopicHandler<OrderPlaced>`. The producer registers
it with `builder.producerTopic(OrdersTopic.class)`, which never overwrites the consumer's settings.

**Registration** ends at `varde.start()`; registering later throws.

## Pushing

```java
varde.push(OrdersHandler.class, "order-42", order);       // always a new task
varde.coalesce(StatsHandler.class, "customer-7", stats);  // merge into one that is waiting and never ran
varde.replace(PricesHandler.class, "sku-1", price);       // cancel ready/scheduled/suspended and dead letters, then add this

varde.topic(OrdersHandler.class).draft("order-42", order)
    .delay(Duration.ofMinutes(10))
    .ttl(Duration.ofHours(1))
    .header("source", "web")
    .push();
```

`replace` needs the topic declared with `TopicOptions.builder().replaceable(true)` (or
`varde.topics.<name>.replaceable=true`), and is refused on any other. That indexes the topic's queued tasks by key, which
costs each of its pushes an index entry, so topics that never replace don't pay for it. `replace` also clears any dead
letters of the key (recording them as `CANCELLED` with their `lastError` preserved), which pairs with `LaneBlocking` to unblock a key when fresh state arrives. To leave `SUSPENDED` tasks and dead letters alone, push a draft
with `.insertion(Insertion.REPLACE_WAITING)`, which cancels only the `READY` and `SCHEDULED` ones.
Changing `replaceable` is a stored-settings change: bump `settingsVersion` with it.

A draft also takes `runAt`, `priority`, `dedupKey` (a second push with the same key is dropped while the first is queued
or running), `batch`, `suspended(reason)` and, for `FAIR` topics, `fairnessKey` (see [fair ordering](#fair-ordering)).
`pushAll` sends many in one transaction.

**Deduplicating for a time window.** `dedupKey(key, window)` drops every windowed push of the key for `window` after the
one that went through, even once its task has finished, so at most one task per key and window is enqueued:

```java
varde.topic(ReportsHandler.class).draft("customer-7", request)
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
`varde.on(connection)` and call `afterCommit()` on it once you have committed. Without that call, workers find the tasks on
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

With Spring, name them in `varde.headers.propagate`. Follow-up tasks get these headers from the task that pushes them, and
[workflow runs](workflows.md#starting-and-operating-runs) hand them on to their children and tasks. A header that a push sets
itself wins. What isn't named there stays on its own task.

`TENANT_ID`, `CORRELATION_ID` and `ACTOR_ID` are also in the MDC while a handler runs, as `tenantId`, `correlationId` and
`actorId`. For a key of your own, use `HeaderKey.ofUuid("order-ref").withMdcKey("orderRef")`, or `varde.headers.mdc`. A handler
that takes a batch has only the values that all its tasks share.

`varde.mdc-headers` is something else: it carries MDC entries, and the handler does not see them as headers.

### Changing a payload type

Adding a field that may be null needs nothing. For any other change, tasks of the old release may still wait in the queue or
among the dead letters. Keep the old type, and say how to get from it to the new one:

```java
PayloadUpcasters upcasters = PayloadUpcasters.builder()
    .topic(OrdersHandler.class, start -> start
        .from(1, OrderV1.class, old -> new OrderV2(old.id(), old.customer(), "NOK"))
        .from(2, OrderV2.class, old -> new Order(old.id(), old.customer(), Money.of(old.currency(), 0))))
    .build();

Varde varde = Varde.builder(ds).codecs(codecs).upcasters(upcasters).build(); // or a bean, with Spring
```

- The topic's payloads are now stored with their version, as content type `json;v=3`. One without a version is version 1.
- The handler only ever sees the newest type. `type(Order.class, ...)` does the same for every topic with that payload.
- **Give every application that pushes to the topic the same chain.** One without it would push payloads without a version, which
  are then read as version 1.
- **In a rolling deploy**, a node of the old release can't read a new payload. It puts the task back for a node that can.
- **Have all nodes on Varde 0.4.0 or later before you add the first chain.** Older nodes ignore the version, and may read a new
  payload as the old type without an error.
- Once no task of a version is left, also not among the dead letters, remove its step. The others keep their numbers.
- `TestTask.upcasted(...)` tests a chain; see [testing](testing.md#without-a-database).

Steps of workflows are not versioned like this; see [changing a workflow](workflows.md#changing-a-workflow-while-runs-are-under-way).

## Follow-up tasks

Pushing from inside a handler stages the task and inserts it in the transaction that completes the current one, only if
that one succeeds. A retry, dead letter or lost claim leaves no orphans. ([`saveCursor`](#long-tasks) inserts them earlier.)

```java
@Override
public Decision handle(Task<OrderPlaced> task) {
    task.onCommit(conn -> markOrderPaid(conn, task.payload().orderId()));
    varde.push(ShipmentsHandler.class, task.identifier(), new Ship(task.payload().orderId()));
    return Decision.success();
}
```

`task.push(...)` does the same explicitly, and `Decision.next(ShipmentsHandler.class, payload)` pushes with the same
identifier and succeeds. Children carry `parentId` and `rootId`, which `VardeAdmin.lineage` follows.

If a commit hook throws, or a follow-up can't be inserted, nothing of the transaction is kept and the attempt has failed,
just as if the handler had thrown: the topic's `retryPolicy` decides whether and when it runs again.

**Spring JDBC, jOOQ, and JPA commit hooks.** With `varde-spring-boot-starter`, you don't need raw JDBC inside
`onCommit` — and no database connection is held while the handler itself runs:

- `VardeCommitHooks.jdbcClient(jdbc -> ...)` and `VardeCommitHooks.jdbcTemplate(jdbc -> ...)` adapt Varde's completion
  connection directly.
- `VardeJooqCommitHooks.using(dsl, ctx -> ...)` and `VardeJooqCommitHooks.dsl(ctx -> ...)` run jOOQ on the same
  completion connection (when `org.jooq:jooq` is on the classpath).
- Inject the auto-configured `VardeCommitTransaction` bean and pass `commitTx.bind(() -> orderRepository.markPaid(...))`
  so existing Spring JDBC / Spring Data JDBC beans join Varde's completion transaction without acquiring a second pool
  connection.
- `VardeJpaCommitHooks.entityManager(emf, em -> ...)` opens a short-lived flush-only Hibernate `EntityManager` on
  Varde's completion connection (prefer `jdbcClient` or jOOQ on hot paths).

## Batches

A batch groups tasks and pushes one `onComplete` task once all of them have finished, however each one ended. Open it,
add tasks in as many pushes and transactions as you like, then seal it:

```java
long batch = varde.batches().create("import-2026-12")
    .onComplete(ImportDoneHandler.class, "import-2026-12", new ImportDone(fileId))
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
        : Decision.deadLetter(new IllegalStateException("import incomplete: " + summary));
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
- `get(id)` returns a `BatchInfo` with its state (`OPEN`, `SEALED`, `COMPLETED`, `CANCELLED`) and counts. Maintenance
  deletes finished batches after `Varde.Builder.batchRetention(...)` (30 days by default, `varde.batch-retention`).

Tasks that are not in a batch never touch the batch table. [`examples/import`](../examples/import) imports a file this way.

## Decisions

| Decision | Effect |
|---|---|
| `success()`, `success(detail)` | Done; `detail` is stored if succeeded outcomes are kept |
| `filtered(reason)` | Done without doing the work; commit hooks don't run |
| `retry(cause)`, `retryAfter(delay, cause)` | Try again with backoff, or after `delay`. Throwing does the same as `retry` |
| `retryUncounted(cause)` | Try again without using up an attempt |
| `later(delay)` | Not now; run again after `delay` |
| `deadLetter(cause)` | Give up at once |
| `suspend(reason)` | Park until an operator resumes it |
| `cancelled()` | Finish as cancelled |

`RetryPolicy.standard()` makes 5 attempts, starting at 1 second and doubling up to 5 minutes with 20% jitter. Change it
with `attempts(n)`, `giveUpAfter(duration)`, `forever()`, `withBackoff(...)`, `deadLetterAt(ValidationException.class)`
and `notCounting(ConnectException.class)`.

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
  whatever your repositories write there.
- **`task.isShuttingDown()`** is true from when the node begins to shut down, so the handler can stop between two chunks. It has
  `shutdownDrainTimeout` for that. `later(Duration.ZERO)` uses up no attempt.
- The cursor is any short text. Each call is a transaction that updates the task's row, so save every second or so, not for every row.
- A revived dead letter goes on from its cursor, unless you revive it with another payload. A replayed task starts over.
- For calls to other systems, add the cursor to `task.idempotencyKey()`, since that is the same for all chunks.
- Failures still add up over the whole task. If it may meet many outages on its way, leave those out with
  `RetryPolicy.notCounting(...)`.

In a unit test, `TestTask` has `withCursor(...)`, `savedCursor()` and `requestShutdown()`. For work that is made of different
steps rather than many rows, use a [workflow](workflows.md).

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

For more steps than this, waits, or undoing, use a [workflow](workflows.md).

### Several threads in one handler

`TopicScope.capture()` gives other threads what belongs to the task: the scope that makes `varde.push(...)` a
[follow-up](#follow-up-tasks), the logging context (MDC), and the current trace.

```java
TopicScope.Context context = TopicScope.capture();
try (var threads = Executors.newThreadPerTaskExecutor(context.threadFactory(Thread.ofVirtual().factory()))) {
    threads.submit(() -> stock.reserve(task.payload()));
    threads.submit(() -> varde.push(ReceiptTopic.class, task.identifier(), receipt)); // commits with the task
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
for an hour without a heartbeat, and its handlers have a `batchDeadline` of a day, as workflows have an `activationDeadline`. It
logs a line that says so. A `nodeLease`, a deadline, an `executionTimeout` or the timeout of a workflow step that you have set
yourself still applies.

- **It counts as being debugged** if a debugger started the JVM, as an IDE does, or if the JVM waited for one (`suspend=y`). With
  Spring Boot DevTools, an open debug port is enough. In production it isn't: a node that crashed there would hold its tasks for
  the whole hour.
- **If you stop the program at a breakpoint**, its lease is still there. The next node that starts on the same machine and in the
  same database ends it, and the task runs again at once. It finds the node through a note in the temporary directory. Until
  then, or if you don't start one, the task waits for the lease to run out.
- **Other nodes** don't take the task over while you are looking at it. They go on with the rest. With `clusterConcurrency`, a
  program that was killed keeps its share of the limit until its lease ends.

`varde.debugging`, or `Varde.Builder.debugging(...)`, turns this off with `false`, and on with `true` for a JVM that isn't
recognized.

## Options

| Option | Default | Meaning |
|---|---|---|
| `ordering` | `FIFO` | `SINGULAR` runs one task per identifier at a time, in order; `FAIR` shares workers fairly between keys |
| `laneBlocking` | `NONE` | For `SINGULAR` topics: `ON_DEAD_LETTER` or `ON_DEAD_LETTER_AND_SUSPENDED` holds later tasks for a key while an earlier one is dead-lettered (or suspended) |
| `maxConcurrencyPerKey` | unset | For `FAIR` topics: the most tasks of one key that run at once, across all nodes |
| `concurrency` | 16 | Handlers running at once on a node (batches, for batch handlers and pipelines) |
| `clusterConcurrency` | unset | About how many run at once on all nodes together, which share it out; see below |
| `batchSize` | 10 | Most tasks one claim takes; never more than `concurrency` for a `TopicHandler` |
| `batchDeadline` | 30 min | A handler is interrupted after this; extend with `task.extendDeadline(...)` |
| `executionTimeout` | unset | A hard limit on one handler execution, which `extendDeadline` can't move past; see below |
| `retryPolicy` | `standard()` | See above |
| `deadLetterAutoRevive` | unset | Automatically revive dead letters after a delay (`DeadLetterAutoRevive.after(...)` or `forever(...)`) |
| `retention` | see below | How long finished tasks are kept |
| `pollInterval` | 250 ms | How often to look for tasks while the node's `LISTEN` connection is down. One statement looks for all idle topics that are due |
| `listeningPollInterval` | 2 s | The same while it is up, as a safety net |
| `synchronousCommit` | engine's | `false` trades the flush on commit for throughput; see below |
| `startPaused` | `false` | Create the topic paused |
| `settingsVersion` | 0 | See below |

Tasks claimed together run in parallel, and a slow one does not hold back the others or the next claim. Topics with a
[`BatchContext`](pipelines.md#batch-contexts) are the exception: there, the whole batch commits together.

**Choosing `concurrency`.** It applies to each topic on each node, so two nodes make up to 32 calls at once by default.
A handler that waits on another service gets through about as many more tasks as you raise it by. One that uses the
database is limited by the connection pool: past about 16 on a pool of 10, throughput grows little while waits for a
connection get longer, also for the rest of the application. Lower it for a service that can't take the calls, or for
topics that share a small pool with web requests. A larger `batchSize` hardly helps a `TopicHandler`. For a batch handler
or pipeline it is the setting to raise, but a batch handler that throws has its whole batch retried.

**A limit for all nodes together.** With `clusterConcurrency(20)`, the nodes that run the topic share out 20 evenly, so four
nodes run up to 5 tasks each, whatever number of nodes you deploy. `concurrency` still limits each node. The limit costs no
extra query, but it is not exact:

- When a node starts or stops, the others share out anew with their next heartbeat, within `heartbeatInterval` (5 seconds).
  Until then, and until tasks that already run are done, more than the limit can run. The share of a node that crashed is free
  once its lease has ended.
- A node with nothing to do doesn't lend its share to a busy one.
- With more nodes than the limit, some nodes run none of the topic's tasks.
- Each node goes by the limit in its own code, so give all of them the same. During an upgrade from 0.3, nodes that still run
  0.3 don't know the limit.

For a limit that is never exceeded, use a `FAIR` topic, push all its tasks with the same `fairnessKey`, and set
`maxConcurrencyPerKey`. For calls per second rather than at once, use a
[rate limit](#rate-limits-circuit-breakers-and-priority-pools-varde-resilience).

Both can be [changed while nodes run](operations.md#change-the-concurrency).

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

**Changing stored settings.** Ordering, `laneBlocking`, `maxConcurrencyPerKey`, retry policy, retention, `replaceable`
and `deadLetterAutoRevive` are stored in `varde.topic`. Bump `settingsVersion`
when you change them: newer nodes then upgrade the row, and older nodes restarting during a rolling deploy leave it alone
and report `DEGRADED` in `health()`. Two nodes that disagree at the same version fail at startup, and the error names the
settings that differ. Changing the ordering moves the topic's queued tasks to the new ordering's lanes in the same
transaction, one `UPDATE` over every task of the topic, so expect it to take a while on a large backlog.

**Dead-letter auto-revive.** Set `deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofHours(1), 3))` (or
`forever(delay)`) when a topic's failures are mostly transient downstream outages. Housekeeping revives dead letters
that are older than the delay, stops after `maxRevives` automatic revivals, and skips paused topics. Manually
reviving a dead letter resets its automatic revival count.

### Fair ordering

On a `FIFO` topic, one tenant that pushes 50,000 tasks makes everyone else wait behind them. `Ordering.FAIR` shares the
workers between fairness keys instead: each claim looks at the next keys in turn and serves those with the fewest running
tasks first, so a key with one task waiting soon runs, however long another key's backlog is.

```java
TopicHandler.forTopic(ReportsTopic.class)
    .configure(opts -> opts
        .ordering(Ordering.FAIR)
        .maxConcurrencyPerKey(2)  // optional: at most 2 tasks per tenant at once, across all nodes
        .concurrency(16))
    .handle(task -> reports.render(task.payload()));

varde.topic(ReportsTopic.class).draft("report-981", request)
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
builder.retentionPurgeCallback(OrdersHandler.class, (conn, batch) -> {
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
    return RecurringSchedule.cron("nightly-digest", DigestHandler.class, "digest", "send",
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

## Rate limits, circuit breakers, and priority pools (`varde-resilience`)

All but the `DeadLetterGuard` work in front of the claim, so tasks they hold back stay queued. Register them as beans or with
`Varde.Builder.extension(...)`.

```java
RateLimit.builder(100, Duration.ofSeconds(1)).burst(20).topics(EmailsHandler.class).build();

CircuitBreaker.builder().topics(PaymentsHandler.class)
    .failureThreshold(5)
    .openDuration(Duration.ofSeconds(30))
    .failureWhen(e -> e instanceof IOException)
    .build();

PrioritizingTaskLimiter.builder(16)
    .priority(OrdersHandler.class, 10)
    .priority(BackfillHandler.class, 0)
    .reserve(10, 4)
    .build();
```

A `RateLimit` keeps its token buckets in Postgres (`varde.rate_limit_bucket`), so all nodes together share one rate and
burst. Nodes that don't run a topic take nothing from its bucket. Each claim costs an extra statement or two, which don't
wait for the disk: if Postgres crashes, a few tokens may be spent twice. Options:

- `.name("partner-api").shared()` puts several topics on one bucket (a shared limit needs a name so another shared limit
  doesn't use the same bucket).
- `.syncFromDatabase()` picks up limits that an operator sets with `VardeAdmin.topic(...).setRateLimit`, on every node within
  one sync interval. A worker the old limit held back waits at most that long before it looks again. A `.shared()` limit is
  set by its own name, `admin.topic("partner-api").setRateLimit(...)`. No topic may have the same name, and it is listed
  among the topics.
- `limit.update(...)` changes the rate on the node you call it on.

A worker without tokens sleeps until the next one is due. With more than 20 a second it sleeps for about 50 ms instead, and
claims the few that came meanwhile together.

A `CircuitBreaker` stops claiming after consecutive failures, then lets one task through to probe. Each node opens its
own, and `health().extensionDiagnostics()` shows the state. Tasks that were already running when it opened no longer count,
so a slow call from before the outage doesn't close it again. `failureWhen` sees a handler that ran for too long as a
`TaskTimeoutException`, and a task that was asked to stop is not a failure. `forceOpen` and `forceClose` do it by hand.

An `AdaptiveConcurrency` is for a system that is up but can't keep up. It lowers how many tasks run at once until the system
copes, so you don't have to find the right [`concurrency`](#options) by trial and error:

```java
AdaptiveConcurrency.builder().topics(PaymentsHandler.class)
    .overloadWhen(e -> e instanceof TooManyRequestsException || e instanceof HttpTimeoutException)
    .targetLatency(Duration.ofSeconds(2))   // optional: slow answers mean overload too
    .min(2)                                 // never fewer than this (default 1)
    .build();
```

Nothing is limited until the first overload. Each overload then halves the number of tasks that run at once. If instead most
of the latest tasks took longer than `targetLatency`, a fifth fewer run. One more may run each time as many as the limit have
succeeded, up to the topic's `concurrency`, so set that to the most you would ever want. To know:

- You have to say what an overload is. Name only failures that come from load, or a bug in the handler slows the topic down.
- A task that hits an overload is retried like any other, which uses up an attempt. `RetryPolicy.notCountingWhen(...)` with the
  same test avoids that.
- Each node finds its own limit and keeps it in memory. A limit that you know, such as 100 calls a second, is better set as a
  `RateLimit`.
- `health().extensionDiagnostics()` shows the limits, and the log says when one is cut, at most once a minute for a topic.

A `DeadLetterGuard` pauses a topic when many of its tasks become dead letters in a short time, which usually means that
something they all need is broken. The rest of the backlog then waits for an operator instead of dying too:

```java
DeadLetterGuard.builder().topics(PaymentsHandler.class)
    .threshold(10)                          // 10 dead letters
    .window(Duration.ofMinutes(1))          // within a minute pause the topic
    .countWhen(e -> !(e instanceof ValidationException))
    .build();
```

It pauses like `VardeAdmin.topic(...).pause(reason, by)`, so the pause holds on every node, the reason shows with the topic
in `/varde/admin` and the dashboard, and the history says the guard did it. Resume the topic when the cause is fixed, and
revive the dead letters. Each node counts the dead letters of the tasks that it ran, so with several nodes a node pauses the
topic once it alone has seen `threshold` of them.

A `PrioritizingTaskLimiter` shares a node-wide pool of worker permits across topics so batch or backfill topics cannot
starve interactive ones on the same pod. Higher integer priorities take freed permits first, and topics with the same
priority take turns. `.reserve(minPriority, permits)` caps lower-priority topics to `maxPermits - permits` combined, so
high-priority tasks start immediately even when a backfill is running. `health().extensionDiagnostics()` shows current permit
usage and waiters.

Each of them applies to every topic the node processes unless you narrow it with `.topics(Handler.class, ...)`,
`.topicNames("name", ...)` or `.appliesTo((topic, options) -> ...)`.

#### Immune system: load shedding, coordinated backoff & canary auto-revive

Three additional extensions in `varde-resilience` provide closed-loop autonomous protection:

- **`PostgresLoadShedder`**: polls Postgres dead tuples on `varde.run_queue`, connection utilization, WAL replay lag
  (falling back gracefully without `pg_monitor`), and pressure on a HikariCP or Agroal pool with hysteresis. Under
  `ELEVATED` pressure each claim of a `FIFO` topic takes one task, and a topic with one free slot gets one every
  `elevatedDefer`, so all of them still move. Under `CRITICAL` pressure they stop. `SINGULAR` (and `.protect(...)`) topics
  are untouched, with zero claim-gate overhead.
- **`CoordinatedBackoff`**: extracts downstream `429` / `Retry-After` durations from handler failures, optionally
  rewrites them as uncounted retries, and publishes the pause window to `varde.claim_backoff` so all nodes in the cluster
  pause claiming together and resume with jitter (zero SQL on the claim hot path). A failure that your handler or retry
  policy sends to the dead letters pauses the topic too, but stays dead.
- **`CanaryAutoRevive`**: hooks `CircuitBreaker` (`HALF_OPEN -> CLOSED`) or a periodic interval, claims a cluster lease
  in `varde.canary_revive`, and revives **1 dead letter** first as a probe. If it fails, the topic is left alone for a
  cooldown that doubles each time, and then the node tries again. If it succeeds, the other tasks that were dead by then
  follow in bounded, rate-limited waves, each when the one before it is through. The ramp stops, and cools down, if half of
  a wave fails, if a wave takes too long, or if a circuit breaker, `PostgresLoadShedder`, or `CoordinatedBackoff` trips.
  A task that dies again in the ramp is not revived by it a second time.

Recommended registration order when combining them:
`PostgresLoadShedder` → `CoordinatedBackoff` → `CircuitBreaker` → `RateLimit` → `AdaptiveConcurrency` →
`PrioritizingTaskLimiter` → `CanaryAutoRevive`.

To write your own, implement `TopicExtension` (claim gates, interceptors, observers and batch contexts) and test it with
`ExtensionHarness` from `varde-junit`. See [extensions](extensions.md).
