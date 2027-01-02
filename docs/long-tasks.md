# Long tasks, steps and signals

This goes on from [tasks](tasks.md), which has the [decisions](tasks.md#decisions) of a handler and the
[options](tasks.md#options) of a topic.

## Timeouts and progress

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

## Long tasks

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
- **Let an exception from `saveCursor` through.** If the connection broke, the chunk may have been saved all the same. The next
  attempt starts from what the database has. If the handler goes on instead, and hooks or follow-up tasks were part of the save,
  the attempt can't save any more and counts as failed, as they could be done twice.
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
steps rather than many rows, use [steps that run once](#steps-that-run-once) or [follow-up tasks](tasks.md#follow-up-tasks).

## Steps that run once

A handler that calls two or three other systems should not call the first one again because the last one failed. Give each call
a name, and its result is saved with the task:

```java
String charge = task.once("charge", String.class, () -> payments.charge(order, task.idempotencyKey() + ":charge"));
String label = task.once("label", String.class, () -> shipping.label(order, charge));
task.once("mail", () -> mail.sendReceipt(order, label));
```

The next attempt gets the saved results instead of running these steps again, after a failure, a crash or a revive.

- **If the node dies between the call and the save, the step runs again.** So still send an idempotency key. For a system that
  takes none, look first whether an earlier attempt got through:
  `task.once("charge", String.class, () -> payments.find(order).orElseGet(() -> payments.charge(order)))`.
  That still misses a call that is under way, as when [two attempts overlap](guarantees.md#running-more-than-once).
- Each step costs one more round trip. No connection is held while its code runs. If you call `once` inside a `@Transactional`
  method, the result is saved when that commits, and forgotten if it rolls back.
- Hooks and follow-up tasks are not saved with a step, as they are with [`saveCursor`](#long-tasks). They wait for the task's success.
- Results go through your `PayloadCodecs`. 32 steps and 64 KB of results are the most a task can have, so return an id and not
  a document.
- A replayed task starts without results, and so does one that is revived with another payload. If you change the type of a
  result, change the step's name too.

For more steps than this, or to wait between them, let each step be a task that pushes the next one. If a step fails for
good, a task on its [`onDeadLetter`](tasks.md#when-a-task-fails-for-good) topic can undo what came before. [`examples/shop`](../examples/shop)
gives the piece back that way.

## Wait for a signal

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
- **Look at the signal before you wait for it**, as above. If a handler returns `waitFor` for a signal that the task got before the
  attempt began, without having called `task.signal`, it runs again at once. If it does the same again, the attempt fails and is
  retried as usual, so the signal isn't lost. It may look in your own tables instead if a signal woke the task: then the task waits
  for the next one.
- **Either the signal or the timeout wins, for good.** A task that has timed out sees `TimedOut` in later attempts too, and
  `varde.signal` returns 0. It also does so when no unfinished task has the identifier. A signal reaches all that have it.
- **A task can wait for one signal after another.** It still sees the earlier ones. To get several of one name, wait for it again
  after each. But a task keeps only the latest value of a name, so if two come at once, it sees one of them. Read what matters
  from your own tables.
- **On a `SINGULAR` topic, a waiting task holds back its key**, as one that waits for a retry does.
- The value can take 48 kB. `varde.signal` locks the tasks until your transaction ends, so end it soon. Until then, they neither
  finish nor run again if their node dies. Other tasks go on.
- `VardeAdmin.explain` and the dashboard tell what a task waits for. `runNow` wakes it without a signal, `cancel` ends it, and a
  push with `replace` puts a new one in its place.
- **A dead letter that is revived keeps its signals**, and what has timed out. With a
  [new payload](operations.md#fix-a-dead-letters-payload) it starts without any, as they answered the old one.

In tests, `tester.drain(...)` stops at tasks that wait for a signal. Signal them, or let the timeout pass with
`tester.advanceClock(...)`. Without a database, `TestTask` has `withSignal(...)` and `withTimedOut(...)`, and
`assertThat(decision).isWaitingFor(PAID)` checks what the handler returned.
[`examples/plain-java`](../examples/plain-java) has a trial that ends when the customer pays, or after two weeks.

## Several threads in one handler

`TopicScope.capture()` gives other threads what belongs to the task: the scope that makes `varde.push(...)` a
[follow-up](tasks.md#follow-up-tasks), the logging context (MDC), and the current trace.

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

## Shutdowns and outages

A node that shuts down claims nothing more and gives its handlers `shutdownDrainTimeout` (30 seconds) to finish. Then it
interrupts those that still run. If such a handler fails, by an exception or by returning a counted `retry`, the attempt doesn't
count and the task is ready for another node at once. A handler that finishes in the next 2 seconds is committed as usual.
A long handler can see the shutdown coming with `task.isShuttingDown()` and [go on elsewhere](#long-tasks).

If the database is out of reach when a handler finishes, the node keeps the result and commits it when the database is back.
It gives up when it loses its lease, or after `nodeLease` (30 seconds), and then the task runs again. `task.onCommit` hooks may
be called more than once meanwhile, but their writes are committed once.

## Breakpoints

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
