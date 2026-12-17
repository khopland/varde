# Varde

[![build](https://github.com/khopland/varde/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/khopland/varde/actions/workflows/build.yml)

A Postgres-native durable task queue for **Java 25 LTS**, **Postgres 17+**, **Spring Boot 4**, and **Jackson 3**.

## Architecture

- **Java + plain SQL state machine (zero PL/pgSQL functions):** All scheduling, retry backoff, fencing, deduplication, and coalescing rules live in small, readable Java classes (`TaskPusher`, `TaskClaimer`, `TaskCompleter`, `TaskFailer`, `NodeLeaseStore`, `TopicStore`, `HousekeepingStore`, `AdminStore`, `AdminQueries`) executing plain SQL against Postgres. Each statement lives once, in [`engine/sql/<family>/*.sql`](varde-core/src/main/resources/io/github/khopland/varde/engine/sql), and `HotStatementPlanTest` checks the generic plan of the hot ones against a seeded million-row queue. The schema ([V001__varde_schema.sql](varde-core/src/main/resources/io/github/khopland/varde/db/V001__varde_schema.sql)) is pure DDL—tables, indexes, constraints, a sequence, and `varde.task_view`, with zero stored procedures.
- **Inline payload storage + horizontal cold split:**
  - `varde.run_queue`: lean hot scheduling rows with inline TOAST-compressed `bytea` payload/headers/metadata and minimal partial indexes (no extra table join on claim or push); multi-row pushes use single-statement `UNNEST` array inserts.
  - `varde.singular_shard`: 64-shard lease table enabling single-statement auto-commit `SINGULAR` claiming and fused `complete_and_claim`.
  - `varde.dead_letter`: cold dead-lettered tasks isolated from `run_queue` heap and autovacuum.
  - `varde.task_outcome`: plain indexed completion log carrying self-contained replayable payloads when retained (`Retention.defaults()` skips recording `SUCCEEDED` rows by default to avoid write amplification), pruned by housekeeping.
- **Lock-free `push()` + 64-way sharded `SINGULAR` claiming:** Application `@Transactional` pushes are plain `INSERT`s — zero `40P01` push deadlocks and zero stalled completions behind slow user transactions.
- **Virtual threads + strict fencing:** Handlers run on Java 25 virtual threads holding no DB connection; every active-task mutation is fenced by `(task_id, claims)`; `task.onCommit(conn -> ...)` commits domain writes atomically with task completion.
- **Runtime hygiene:** Dedicated 2-connection Hikari heartbeat pool, single post-commit debounced `NOTIFY` (with `originNodeId` self-echo filtering), event-driven `next_wake_at` housekeeping, and opt-in `synchronous_commit = off` (engine-wide or per-topic) for async-WAL throughput.

## Quick Start (Spring Boot 4)

Import `varde-bom` and add `varde-spring-boot-starter` (see [examples/quickstart](examples/quickstart)):

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.khopland.varde</groupId>
      <artifactId>varde-bom</artifactId>
      <version>0.1.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

Releases are on Maven Central; [CHANGELOG.md](CHANGELOG.md) says what changed in each one.

```java
// 1. Define a topic handler (topic name defaults to kebab-case "orders", or override with @VardeName)
@Component
public class OrdersHandler implements TopicHandler<OrderPlaced> {

    @Override
    public void configure(TopicOptions.Builder options) {
        options.ordering(Ordering.SINGULAR)
            .concurrency(4)
            .batchSize(10);
    }

    @Override
    public Decision handle(Task<OrderPlaced> task) {
        // External calls happen with NO DB connection held
        task.onCommit(conn -> markOrderFulfilled(conn, task.payload().orderId()));
        return Decision.success();
    }
}

// 2. Push atomically inside your existing @Transactional service method — no *Ref constants needed
@Transactional
public void placeOrder(OrderPlaced order) {
    jdbc.update("INSERT INTO orders (id, status) VALUES (?, 'PENDING')", order.orderId());
    varde.push(OrdersHandler.class, order.orderId(), order);
}
```

Handlers that use default or YAML-configured options only need to implement `handle(...)` (all handler interfaces are
`@FunctionalInterface`s). For cross-service producer/consumer splits where the producer does not depend on the handler
class, declare a shared marker interface `interface OrdersTopic extends TopicSpec<OrderPlaced> {}` (with optional
`@VardeName("orders")`) and have the consumer implement `OrdersTopic, TopicHandler<OrderPlaced>`.

The derived name is what Postgres stores, so renaming a handler class without `@VardeName` starts a new topic and
leaves queued tasks on the old one. Put `@VardeName` on anything you run in production. Handlers are registered before
`varde.start()`, which freezes the set of topics, feeds and workflows; registering later throws.

`concurrency` caps how many handlers of a topic run at once on a node. `batchSize` caps how many tasks one claim
takes; a claimed batch runs in parallel and never exceeds `concurrency`. Tasks that finish together are committed
together, and a slow task does not hold back the rest of its batch or the next claim (except on topics with a
[`BatchContext`](#batch-contexts), which spans the whole batch). For a `BatchTopicHandler`, `concurrency` is the
number of batches in flight. Pushes through `varde.on(connection)` on a non-auto-commit connection wake workers only
after you call `afterCommit()` on the returned pusher; otherwise they wait for the next poll.

A producer can withdraw work it queued earlier with `varde.cancelPending(topic, identifier)` (or the same method on
`varde.on(connection)`). It runs in the caller's transaction, like a push, and cancels every ready or scheduled task
for that identifier that no worker has claimed yet; those tasks finish as `CANCELLED`. Tasks that were ever claimed,
including ones waiting to retry, are left alone. It returns how many tasks it cancelled.

```java
@Transactional
public void cancelOrder(long orderId) {
    orders.markCancelled(orderId);
    varde.cancelPending(ShipmentsHandler.class, "order-" + orderId); // rolls back with the order update
}
```

Idle workers elect a single poller per topic (rather than polling from every concurrency slot) and poll every
`pollInterval` (250 ms) only while the node's `LISTEN` connection is down. While it is up, pushes, completions, admin
actions, and housekeeping on any node wake workers directly, so an idle topic re-polls only once every
`listeningPollInterval` (2 s, never shorter than `pollInterval`) as a safety net.

A handler can enqueue follow-up work with `task.push(...)` / `task.pushAll(...)` / `task.coalesce(...)`. The drafts
are staged in memory and inserted inside the task's completion transaction only when it returns
`Decision.success()`, so a retry, dead letter, or lost claim never leaves orphaned children. Each child records
`parentId` and `rootId` lineage (also available as `task.parentId()` / `task.rootId()`). Ready children wake workers
on every node as soon as the completion commits, and delayed children wake the housekeeper.

```java
@Component
public class OrdersHandler implements TopicHandler<OrderPlaced> {
    private final Varde varde;

    public OrdersHandler(Varde varde) { this.varde = varde; }

    @Override
    public Decision handle(Task<OrderPlaced> task) {
        task.onCommit(conn -> markOrderPaid(conn, task.payload().orderId()));
        // Automatically staged onto the current task via TopicScope — commits atomically with lineage!
        varde.push(ShipmentsHandler.class, task.identifier(), new Ship(task.payload().orderId()));
        varde.coalesce(CustomerStatsHandler.class, task.payload().customerId());
        return Decision.success();
    }
}
```

Topic settings persisted in `varde.topic` (ordering, retry policy, and retention)
are guarded by `TopicOptions.Builder.settingsVersion(int)` (default `0`). Bump `settingsVersion` when changing stored
settings: newer nodes upgrade the row, conflicting nodes at the same version fail startup fast, and older nodes
restarting during a rolling deploy leave the row intact while reporting `DEGRADED` in `health()` with every differing
field. Producer-only services can register `builder.producerTopic(OrdersTopic.class)` (without `TopicOptions`) to stay
non-owning and never overwrite consumer settings or report config drift.

## Pipelines

When a handler is really a few steps, and some of them should run once for the whole batch, implement
`PipelineHandler<T>`. Each step gets what the one before it returned, so the compiler checks the chain:

```java
@Component
public class OrdersHandler implements PipelineHandler<Order> {
    record WithCustomer(Order order, Customer customer) {}
    record Scored(Order order, Customer customer, Score score) {}

    // ... constructor injection, configure(...) and @VardeName work as in any handler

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
| `fetchAll` | Loads something by key with one call for the batch; tasks whose key is missing get the decision you give |
| `parallel` | Makes two calls for a task at the same time and combines the results |
| `batch` | Makes one call for all tasks still active and returns one result per task, in order |
| `sendAtEnd` | Hands a message to a [`BatchSender`](#batch-contexts), sent in one call once the batch is decided |
| `finish` | Returns the final decision |

- **Failures stay small.** An exception in `check`, `then`, `parallel` or `finish` retries that task only. An exception
  in `fetchAll` or `batch` retries the tasks still active.
- **`concurrency` counts batches**, as for a `BatchTopicHandler`. Within a batch, per-task steps run one task at a time;
  raise `concurrency` or use `batch` when a step waits on a slow service.
- **Not durable between steps.** A retry starts from the first step. Use a [workflow](#durable-workflows-varde-flow) when
  finished steps must not run again.
- **Testing.** `Pipeline.of(new OrdersHandler(...)).handle(List.of(TestTask.of("order-1", order)))` runs the steps without
  a database.

## Batch Contexts

A `BatchContext` is created once per claimed batch, whatever the kind of handler, exposed via
`task.context(Type.class)`, and flushed via `apply(tasks, decisions)` before Varde commits the batch. Use it for
lookups shared by a batch, or to collect work and send it in one call at the end.

For the second case, extend `BatchSender<M>`. Any handler can add messages while it runs, and `send` gets those of the
tasks that ended in `Decision.success()`:

```java
public final class AuditSender extends BatchSender<AuditEvent> {
    private final AuditClient client;

    public AuditSender(AuditClient client) { this.client = client; }

    @Override
    protected void send(List<AuditEvent> events) { client.sendAll(events); }
}

// Register on Varde.Builder (or expose as a Spring @Bean with varde-spring-boot-starter)
builder.batchContext(BatchContextRegistration.of(AuditSender.class, (topic, tasks) -> new AuditSender(client)));

// In a TopicHandler or BatchTopicHandler; a pipeline uses .sendAtEnd(AuditSender.class, ...)
task.context(AuditSender.class).add(task, new AuditEvent(task.idempotencyKey(), score));
```

`send` runs before the tasks commit. If it throws, the tasks with messages retry; if the commit fails after it returned,
they run and send again. Messages are therefore sent at least once, so include something the receiver can deduplicate
on. When a message must go out only if the task commits, `task.push(...)` it to a topic of its own instead.

For anything else, implement `BatchContext` directly: `apply(tasks, decisions)` sees every decision and may change them.
Use `BatchContextRegistration.of(Producer.class, Consumer.class, factory)` to expose one context under two interfaces,
or `BatchContextRegistration.builder(name, factory).bind(...).topics(...).build()` to scope it to specific topics.
For JDBC batch writes that must commit in Varde's completion transaction, override `onCommit(List<? extends Task<?>> succeeded)`
and return a `CommitHook` (returning `null` keeps Varde's single-statement auto-commit fast path).
Topics with no matching registrations pay zero per-batch overhead.

## Encrypted Topics (`varde-crypto`)

`varde-crypto` keeps personal data out of Postgres: the payload, the raw identifier, the subject id, and sensitive
headers travel inside an AES-256-GCM envelope; the stored identifier is a per-subject HMAC token; errors are scrubbed
before they reach `dead_letter.last_error`; and `shred(subjectId)` makes every task of that subject unreadable
(handlers then cancel or dead-letter it, per `varde.crypto.on-shredded`).

With the starter, setting the keys is enough to get a `VardeCrypto` bean backed by `PostgresKeyStore`:

```yaml
varde:
  crypto:
    keks:                                  # base64, 32 bytes each; wrap the per-subject keys stored in Postgres
      kek-2026: ${VARDE_KEK_2026}
    subject-hash-key: ${VARDE_SUBJECT_HASH_KEY}   # base64, >= 32 bytes; hashes subject ids
```

Define your own `KeyWrapper` bean to keep KEKs in a KMS or Vault (the key store is still built from it), or your
own `KeyProvider` or `VardeCrypto` to replace the rest. Encryption is explicitly **opt-in**: implement
`EncryptedTopicHandler<T>` (or `EncryptedBatchTopicHandler<T>`) on topics carrying personal data, leaving normal
`TopicHandler<T>` topics readable in Postgres:

```java
@Component
public class NoticesHandler implements EncryptedTopicHandler<Notice> {
    @Override
    public Decision handle(VardeCrypto.DecryptedTask<Notice> task) {
        mailer.send(task.sensitiveHeaders().get("email"), task.payload());
        return Decision.success();
    }
}

// Push encrypted tasks via VardeCrypto:
crypto.push(varde, NoticesHandler.class, subjectId, rawIdentifier, notice, Map.of("email", email));
// Plain Java registration (Spring Boot auto-discovers EncryptedTopicHandler beans when VardeCrypto is configured):
builder.internalTopic(crypto.wrap(new NoticesHandler()));
```

An encrypted topic is a `TopicSpec<byte[]>` to the rest of Varde, so `varde.push(NoticesHandler.class, id, notice)`
does not compile: plaintext only gets in through `VardeCrypto`.

Inside a batch handler, `VardeCrypto.decrypted(task)` gives a step the subject, raw identifier, and sensitive headers.

The wrappers decide tasks so that nothing written back to Postgres can carry personal data:

- Retry and dead-letter errors are replaced by a scrubbed `RedactedException`, and `Decision.filtered(reason)` is
  recorded with the reason `Redacted`, because filter reasons land in `task_outcome.last_error` too.
- A missing, malformed, or tampered envelope dead-letters. A `KeyProvider` failure (a database or KMS outage, or a
  misconfigured provider) retries with a scrubbed error, so tasks resume once the keys are reachable again.
- `PayloadCodecs.builtIn()` is always appended after the codecs you pass, so `String`, `byte[]`, and `Void` topics
  work alongside Jackson.

## Durable Feeds (`varde-feed`)

`varde-feed` reads external streams and queues into Varde with Postgres-backed cursors (`varde.feed`,
`varde.feed_partition`, `varde.feed_replay`, `varde.feed_history`, `varde.feed_seen_key`), per-partition `SINGULAR`
polling, fast in-memory `accept(entry)` filtering, persistent cross-page `dedupKey(entry)` deduplication, atomic direct
DB writes (`ctx.connection()`) and task dispatching (`ctx.push(...)` / `ctx.draft(...)`) inside `onEntry` / `onPage`,
pause/resume with reason/actor metadata, start-paused creation, cursor seeks, read-only peeking (`peekBeginning`,
`peekAt`, `peekBackward`, `peekCurrent`), `inject(...)` for made-up entries, and bounded range replays. Cursor-backed feeds
support `FeedDirection.FORWARD`, `FORWARD_ONCE`, `BACKWARD`, and `BACKWARD_THEN_FORWARD` (via `ReverseCursorSource`),
plus `stopWhen(entry)` and manual `complete(...)` / `resetAndRestart(...)`:

```java
@Component
public class ReleasesFeed implements FeedHandler<FeedItem> {
    @Override
    public FeedSource source() {
        return WebFeeds.atom("https://example.com/releases.atom");
    }

    @Override
    public boolean accept(FeedItem item) {
        return item.title() != null;
    }

    @Override
    public void onEntry(FeedItem item, FeedContext ctx) {
        ctx.draft(ReleasesHandler.class, item.id(), item.title()).dedupKey(item.id()).push();
    }
}

// Plain Java (Spring Boot auto-discovers FeedHandler beans automatically):
VardeFeeds feeds = VardeFeeds.of(new ReleasesFeed());
Varde varde = Varde.builder(dataSource)
    .configure(feeds)
    .handler(new ReleasesHandler())
    .build();
```

Sources implement `CursorSource` (seekable/replayable), `AckSource` (broker ack after Postgres commit, halting on
poison deliveries by default with operator `skipFailing(...)`), or `LiveSource`. Add the source module you need:
`varde-feed-web` (Atom, RSS, JSON Feed, JSON-Seq, NDJSON, SSE, HTTP API), `varde-feed-kafka`, `varde-feed-rabbitmq`,
`varde-feed-sqs`, or `SqlFeeds` in `varde-feed` itself; use `varde-feed-test` for in-memory sources and TCKs.

### Publishing a feed

A published feed goes the other way: your code appends events, and configuration decides where they go. The code that
appends takes only the feed's interface, so you can add Kafka, Atom or JSON Feed later without touching it:

```java
public interface OrderEvents extends PublishedFeed<OrderEvent> {}

@Component
public class PayOrderHandler implements TopicHandler<PayOrder> {
    private final OrderEvents orderEvents; // Varde implements it

    public PayOrderHandler(OrderEvents orderEvents) {
        this.orderEvents = orderEvents;
    }

    @Override
    public Decision handle(Task<PayOrder> task) {
        orderEvents.append(task.identifier(), new OrderEvent(task.identifier(), "PAID"));
        return Decision.success();
    }
}

// Where the events go, in one place:
@Bean
FeedPublication<OrderEvent> orderEventsPublication() {
    return FeedPublication.of(OrderEvents.class, out -> out
        .to("kafka", KafkaSink.topic("orders", "kafka:9092"))                // varde-feed-kafka
        .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem))  // varde-feed-web
        .serve("/feeds/orders.json", JsonFeedFormat.of("Orders", this::toItem))
        .retention(Duration.ofDays(30)));                                    // default 7 days
}

private void toItem(FeedEvent<OrderEvent> event, FeedItem.Builder item) {
    item.title("Order " + event.key() + " is " + event.value().status());
}
```

With Spring Boot, every `PublishedFeed` interface in your application's packages becomes a bean. For one outside them,
or in plain Java, get it from `VardeFeeds`:

```java
VardeFeeds feeds = VardeFeeds.builder()
    .publish(OrderEvents.class, out -> out.to("kafka", KafkaSink.topic("orders", "kafka:9092")))
    .build();
Varde varde = Varde.builder(dataSource)
    .configure(feeds)
    .handler(new PayOrderHandler(feeds.publisher(OrderEvents.class)))
    .build();
```

`Varde.start()` fails if you append to a feed that has no `FeedPublication`. The interface may have default methods,
such as `paid(Order order)`, that call `append`. In a unit test, pass a lambda: `new PayOrderHandler((key, event) ->
events.add(event))`.

**Appending.** The event is stored in Postgres with the work it belongs to, and is gone if that work is rolled back:

| Where | Call | The event commits with |
|---|---|---|
| Task handler | `orderEvents.append(...)` | the task's success; a failed attempt appends nothing |
| Batch handler, or a thread the handler started | `orderEvents.from(task).append(...)` | that task |
| Workflow | `flow.transactVoid("paid", conn -> orderEvents.on(conn).append(...))` | the step, exactly once across replays |
| `FeedHandler` | `orderEvents.on(ctx.connection()).append(...)` | the page and its cursor |
| `@Transactional` method | `orderEvents.append(...)` | the Spring transaction |
| Your own JDBC transaction | `orderEvents.on(conn).append(...)` | that transaction |
| Anywhere else | `orderEvents.append(...)` | nothing: stored at once |

A bare `append(...)` throws in workflow code and in a `FeedHandler`, where the event would be repeated or lost. It can't
tell when a handler calls it from an executor or a thread of its own: there it stores the event at once, so use
`from(task)`.

**Sinks.** `to(name, sink)` pushes every event to another system, in order, usually within a fraction of a second. Each
sink is a feed of its own named `<feed>-to-<name>` (`order-events-to-kafka`), so it has a saved position, retries with
backoff, metrics, pause, seek and replay (`feeds.sink(OrderEvents.class, "kafka")`), and settings under
`varde.feed.feeds.order-events-to-kafka.*`. One that is down holds back neither your code nor the other sinks. Delivery
is at least once; `FeedEvent.id()` (the `varde-event-id` header in Kafka) stays the same when an event is sent again. A
new sink starts with the oldest event kept, or with `StartAt.LATEST` at the next one. For another system, implement
`FeedSink`; it is one method, `send(List<FeedEvent<E>>)`.

**Served documents.** `serve(path, format)` describes a document with the newest events, links to older ones and `ETag`
support. It opens no endpoint, because only your application knows who may read the feed. With Spring MVC you expose it
with `PublishedFeedEndpoints`, either from a controller, behind whatever guards your controllers:

```java
@GetMapping("/feeds/orders.atom")
@PreAuthorize("hasAuthority('orders:read')")
ResponseEntity<byte[]> orders(RequestEntity<?> request) {
    return PublishedFeedEndpoints.respond(feeds, "/feeds/orders.atom", request); // feeds is the VardeFeeds bean
}
```

or as routes for every served document at once, with a filter for your own checks if your security configuration doesn't
cover their paths:

```java
@Bean
RouterFunction<ServerResponse> feedRoutes(VardeFeeds feeds) {
    return PublishedFeedEndpoints.routes(feeds).filter((request, next) -> access.mayRead(request)
        ? next.handle(request)
        : ServerResponse.status(HttpStatus.FORBIDDEN).build());
}
```

The links are absolute and made from the request, so behind a proxy set `server.forward-headers-strategy`. With another
web framework, call `feeds.serve(path, address, ifNoneMatch)` and write out the response it returns. For another format,
implement `FeedFormat`.

**Order and retention.** Events get their position when they are committed, so every sink and document sees the same
order, and an event from a slow transaction comes late rather than being missed. Events are deleted when the retention
is over, even if a sink has not sent them. That sink then stops with an error instead of skipping them;
`resetToBeginning` lets it go on with the oldest event left.

## Durable Workflows (`varde-flow`)

A workflow is plain Java that survives restarts, retries and long waits. Each run executes in activations: the code
runs from the start every time, and every `Flow` call that completed before (steps, transactions, `now()`, `uuid()`,
timers) returns its recorded result from the run's journal (`varde.flow_event`) instead of running again.

```java
record Stage(String status) {}

@Component
public class OrderFulfillmentWorkflow implements WorkflowHandler<OrderRequest, Receipt> {
    private final Payments payments;
    private final OrderRepo orders;

    public OrderFulfillmentWorkflow(Payments payments, OrderRepo orders) {
        this.payments = payments;
        this.orders = orders;
    }

    @Override
    public Receipt run(Flow flow, OrderRequest req) throws Exception {
        flow.publish(new Stage("CHARGING"));
        Charge charge = flow.use(payments).charge(req.customerId(), req.totalCents()); // step "Payments.charge"
        flow.sleep(Duration.ofHours(1));                                                // parks; no thread held
        Receipt receipt = flow.transact("mark-paid", conn -> orders.markPaid(conn, req.orderId(), charge.id()));
        flow.publish(new Stage("DONE"));
        return receipt;
    }
}

// Plain Java (Spring Boot auto-discovers WorkflowHandler beans automatically):
VardeFlows flows = VardeFlows.of(new OrderFulfillmentWorkflow(payments, orders));
Varde varde = Varde.builder(dataSource).codecs(jacksonCodecs).configure(flows).build();
varde.start();

RunHandle<Receipt> run = flows.start(OrderFulfillmentWorkflow.class, "order-42", request); // joins @Transactional
run.query(Stage.class);                                                                    // Optional[Stage[CHARGING]]
Receipt receipt = run.await(Duration.ofMinutes(5));
```

- **One activation at a time.** Each workflow gets a `SINGULAR` driver topic `flow.<name>` keyed by the run id. Every
  journal write is fenced on the run's activation number, so a paused node that lost its lease cannot record anything
  after a newer activation took over (`FenceLostException`).
- **Exactly once where it matters.** `transact` runs your SQL in the transaction that records the step. Other steps
  run at least once and get a deterministic idempotency key (`<workflow>/<runId>/<seq>`) for external APIs.
- **Determinism is checked.** A call whose kind or name differs from the journal, or code that returns before
  replaying the whole journal, throws `NonDeterminismException`: the run becomes `STUCK` and its driver task is
  dead-lettered with the journal kept. Deploy matching code and revive the dead letter to resume.
- **Failures retry, then fail the run.** When the workflow throws, the activation is retried with
  `WorkflowOptions.retryPolicy` (replaying completed steps) until it fails `maxAttempts` times in a row without
  recording progress; the run then ends `FAILED` and `await` throws `FlowFailedException`.
- **Signals and waits.** Signals are plain record/class types (resolved via `@VardeName` or kebab-case class name):
  `flows.signal(runId, Approval.class, approval, webhookEventId)` (or `run.signal(approval)`) stores the signal in the
  run's inbox and wakes it in the caller's transaction; a repeated deduplication key is dropped. The workflow takes
  signals in arrival order with `flow.await(Approval.class)`, `flow.await(Approval.class, timeout)`, or
  `flow.awaitAny(Wait.signal(Approval.class), Wait.signalWhere(Amount.class, a -> a.cents() > 100), Wait.timer(Duration.ofHours(24)))`,
  which returns a sealed `WaitResult` (`Signalled`, `TimedOut`, or `ChildFinished`) for pattern matching.
- **One run per business key.** `KeyUniqueness.FOREVER` (default), `WHILE_OPEN` or `forDuration(window)`; a duplicate
  start returns the existing run with `created() == false`.
- **Testing.** `FlowTester.of(flows, ext.tester())` drives runs on `varde-junit`'s movable clock: `drive`, `runToEnd`
  (skipping timers and backoffs), and `crashAfterEachStep`, which crashes the run after every journal entry and checks
  that each replay reaches the same result.

`RunHandle.await` is woken by a `NOTIFY` on `<schema>_flow_done` from whichever node finishes the run (the first
await on a node opens one `LISTEN` connection) and re-reads the run every second as a fallback.

Workflow values (input, output, step results, signal payloads, published state) are stored with the engine's codecs.
Parallel branches, child workflows, sagas and the admin API come in later releases.

## Operations (`VardeAdmin` and `varde-ui`)

`varde.admin()` covers day-one operator work. Every action that makes work runnable announces the affected
topics through `NOTIFY`, so workers on other nodes wake immediately, even when the action runs on a node that
does not process the topic (a separate admin service or UI pod).

| Need | `VardeAdmin` |
|---|---|
| Inspect a topic | `stats`, `queuedTasks` (ready / scheduled / suspended / active, keyset-paged by task id), `activeTasks`, `deadLetters` (newest first, or keyset-paged by task id), `recentOutcomes` |
| Look back in time | `outcomes` (finished tasks in a `[from, to)` window, optional outcome filter, keyset-paged newest first), `outcomeCounts` (per outcome for one topic or every topic), `resolveTaskId(timestamp, preceding)` |
| Find a task anywhere | `find(taskId)`, `lineage(taskId)` (full parent/root tree across queue, dead letters, and outcomes), `searchByIdentifier` |
| Dry-run bulk actions | `count(SelectorScope, Selector)` (total matching rows), `preview(SelectorScope, Selector)` (up to `limit` matching `TaskSummary` rows) |
| Live rate limits | `setRateLimit(topic, permits, per, burst[, updatedBy, expectedRevision])`, `clearRateLimit(topic[, expectedRevision])`, `rateLimits()` (persisted in `varde.topic_rate_limit`, synced by `RateLimit.builder().syncFromDatabase(...)`) |
| Unstick work | `runNow` (scheduled -> ready), `reviveDeadLetters`, `reviveWithPayload` (codec-validated edit), `replay` (re-run a finished task), `resumeSuspended` (suspended -> ready) |
| Park work | `suspend` (ready/scheduled -> suspended, or from a handler via `Decision.suspend(reason)` or enqueue via `TaskDraft.Builder.suspended(reason)`), `pushRaw` (enqueue raw payloads/headers directly) |
| Move work | `reschedule(runAt)` (ready/scheduled tasks; never active ones), `reprioritize(priority)` (`FIFO` topics only) |
| Remove work | `cancel` (ready/scheduled/suspended tasks finish as `CANCELLED`; active tasks get a cancel request), `discardDeadLetters` |
| Stop a topic | `pause(topic[, reason, pausedBy])` / `resume` (cluster-wide; queued tasks keep their place; new topics can also start paused via `TopicOptions.Builder.startPaused` or `Varde.Builder.startNewTopicsPaused`) |
| Retire a topic | `deleteTopic` (removes the topic row, its dead letters, and its outcomes) |
| Cluster state | `topics`, `nodes`, `queueSnapshots` |

Every mutation takes explicit task ids or a `VardeAdmin.Selector`: one topic, optional filters (exact identifier,
created / dead-lettered / completed time ranges, error-text substring, exact header values via `header(key, value)`,
header key presence via `headerExists(key)`, queue state, outcome) and a required `limit`
of at most 10,000. A selector call is one SQL statement that touches at most `limit` rows, skips rows a concurrent
claim or admin call has locked (`FOR UPDATE SKIP LOCKED`), and returns how many it changed, so incidents are handled
in a loop without scripting task ids:

```java
// A bad deploy dead-lettered 50k tasks with the same error: revive them 1,000 at a time
Selector failed = Selector.builder(OrdersHandler.class).errorContains("NoSuchMethodError").limit(1_000).build();
while (admin.reviveDeadLetters(failed) > 0) { }

// Downstream outage: push every queued task for the topic out by 30 minutes (compute runAt once)
Instant runAt = Instant.now().plus(Duration.ofMinutes(30));
Selector queued = Selector.builder(OrdersHandler.class).limit(1_000).build();
while (admin.reschedule(queued, runAt) > 0) { }

// Cancel one customer's queued work
while (admin.cancel(Selector.builder(OrdersHandler.class).identifier("customer-42").limit(1_000).build()) > 0) { }
```

An operation rejects filters that do not apply to it (for example `errorContains` on `cancel`), and rows it has
already changed are not selected again, so these loops end. `replay(selector)` is the exception: outcomes remain
after a replay, so it pages with `ReplayResult.lastTaskId()` and should be bounded with `completedBetween`.
`reschedule` to a time at or before now behaves like `runNow`. `reprioritize` is refused on `SINGULAR` topics,
because a key's tasks run in `(priority, task id)` order and changing that while tasks wait could let a later task
overtake an earlier one.

`discardDeadLetters` records outcome `DISCARDED` with the last error and payload copy without re-running the poison
task. A discarded task can be replayed while its `task_outcome` row is still retained.

`deleteTopic` is strict and throws `VardeAdmin.TopicInUseException` without changing anything while the calling
node registers the topic, the topic still has ready, scheduled or active tasks, or a `varde-recurring` schedule
targets it. Postgres does not record which topics other nodes use, so redeploy every node without the topic
before deleting it; a node that still has the topic cached would keep pushing to the deleted id. The topic row and
its dead letters go in one transaction, then outcomes are deleted in batches. Pushing to or registering the same
name later creates a new topic. Topic ids are never reused, and `smallint` caps the total ever created at 32,767.

The `varde-ui` dashboard exposes the same actions: per-topic queued tasks with run-now and cancel, dead letters
with revive and discard (one at a time, or all of a topic's dead letters at once, optionally for one identifier),
outcome history with a time window, outcome filter, counts and paging, outcome replay, pause/resume, topic delete
(offered for topics with no queued tasks), identifier search, and node liveness. Every `POST` needs an
authorizer and the `X-Varde-Csrf` header, and `Host`/`Origin` are checked on every request.

## Inspection View (`varde.task_view`)

`varde.task_view` provides one row per task across `run_queue`, `dead_letter`, and `task_outcome`
(`state` is `ready`, `active`, `scheduled`, `suspended`, `dead_letter`, `succeeded`, `cancelled`, `expired`,
`discarded`, or `filtered`) for ad-hoc SQL inspection and `VardeAdmin` lookups. Handlers that return
`Decision.success(detail)` store the detail string on retained `SUCCEEDED` outcomes (readable via
`CompletedTask.detail()` / `TaskSummary.detail()`) and emit it on `TaskEvent.Completed`.

In Spring Boot applications with multiple `DataSource` beans, qualify the Varde database with `@VardeDataSource` (or
name the bean `vardeDataSource`). When `varde-feed` is on the classpath alongside `varde-spring-boot-starter`,
`VardeFeedAdminController` can be enabled with `varde.admin.enabled=true` to expose feed inspection, pause/resume,
peek, seek, replay, completion, and dedup-clear endpoints.

## 1.0 Scope

These are deliberate choices, not omissions:

- **No stored task outputs.** `task.onCommit(conn -> ...)` writes results, cursors, and domain state atomically with
  completion, and `task.push(...)` hands data to the next step. Stored outputs will be revisited only for a concrete
  consumer that needs them.
- **Retention per outcome.** `TopicOptions.retention(Retention)` sets how long each outcome (succeeded, filtered,
  cancelled, expired, discarded) keeps its `task_outcome` row. By default, `SUCCEEDED` outcomes are not written
  (`Duration.ZERO`) so the high-volume happy path pays zero outcome-table writes, while non-success outcomes are kept
  for 7 days. Override globally via `Varde.Builder.defaultRetention(Retention)` or per topic. Dead letters stay until
  revived or discarded unless `Retention.withDeadLetters(...)` gives them an expiry. Housekeeping
  deletes expired rows.
- **Runtime floor.** Java 25 LTS, Spring Boot 4, Jackson 3, and Postgres 17+. Older JVMs, Jackson 2, and Postgres
  15/16 are not tested.
- **Ordering and insertion modes.** `FIFO` and 64-shard `SINGULAR` are the orderings in
  the core state machine, paired with `Insertion.APPEND`, `Insertion.COALESCE`, and `Insertion.REPLACE` (atomically
  supersedes waiting `READY`/`SCHEDULED` tasks for the same `(topic, identifier)` as `CANCELLED` and inserts the new
  task). There are no groups, lanes, or `suspendedUntil` (durable feed ingestion lives in `varde-feed` on top of
  `SINGULAR` topics). Topic-level traffic controls are built on top via the JVM `TopicExtension` API (`ClaimGate`,
  `TaskInterceptor`, `BatchInterceptor`) without modifying SQL claiming. `varde-resilience` ships two:
  - `RateLimit` (`varde-resilience`) is a token bucket in front of the claim, so tasks over the rate stay queued
    instead of being claimed and held: `RateLimit.builder(100, Duration.ofSeconds(1)).burst(20).topics(EmailsHandler.class).build()`.
    Add `.shared()` to put several topics on one bucket. `limit.update(200, Duration.ofSeconds(1))` changes the rate
    at runtime on the node it's called on, for example from your configuration's change listener. Call it on every
    node.
    - **Default:** the limit is per node, so N nodes run up to N times the rate.
    - **`.acrossNodes()`:** makes it a cluster-wide limit. Each node takes `1/N` of the rate and burst, where N is
      the number of live nodes in `varde.node`. Nodes are counted again every 5 seconds, so the split follows
      nodes as they start and stop. This costs one small query per count and no writes.
    - **What it counts:** push-only nodes don't register in `varde.node`, so they don't take a share. Every node
      that processes tasks does, even if it doesn't process the limited topics; in that case the cluster runs
      below the rate.
  - `CircuitBreaker` (`varde-resilience`) stops claiming while a downstream system fails, then probes with one task:
    `CircuitBreaker.builder().topics(PaymentsHandler.class).failureThreshold(5).openDuration(Duration.ofSeconds(30))
    .failureWhen(e -> e instanceof IOException).build()`. Each node opens its breaker on its own, after the
    threshold of failures it sees itself. Its state shows in `health().extensionDiagnostics()`.

  Register them with `Varde.builder(ds).extension(...)`. To unit-test your own extension without a database, use
  `ExtensionHarness` from `varde-junit`. It runs gates and interceptors exactly as the engine does, on a clock the
  test moves. `liveNodes(n)` sets how many nodes `admin().nodes()` reports.

## Testing (`varde-junit`)

Add `varde-junit` in `test` scope. Plain JUnit 6 tests use `VardeExtension`, which starts an engine on a fresh
embedded Postgres 17 database (cloned from a pre-migrated template in milliseconds, no Docker) for every test method:

```java
@RegisterExtension
final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new OrdersHandler()));

@Test
void fulfils() {
    ext.varde().push(OrdersHandler.class, "order-42", order);
    ext.tester().drain(OrdersHandler.class);
}
```

### Spring Boot tests (`@VardeTest`)

With `varde-spring-boot-starter` on the classpath and `varde-junit` in `test` scope, annotate a `@SpringBootTest`
with `@VardeTest`. No extra configuration classes, test properties, or `@DirtiesContext` are needed:

```java
@SpringBootTest
@VardeTest
class OrderFlowTest {

    @Autowired OrderService orders;
    @Autowired VardeTester varde;

    @Test
    void committedOrderIsFulfilled() {
        orders.placeOrder("ord-42");
        varde.assertPushed(OrderFulfillmentHandler.class, 1);
        varde.drain(OrderFulfillmentHandler.class);   // runs until nothing runnable is left, no polling loops
    }

    @Test
    void hourlyDigestFires() {
        varde.advanceClock(Duration.ofHours(1)); // also fires due varde-recurring schedules
        varde.drain(OrderDigestHandler.class);
    }
}
```

`@VardeTest` does the following:

- **Movable clock.** A `VardeTestClock` is wired into the auto-configured `Varde` (through a `VardeConfigurer`) and
  into `VardeScheduler` when `varde-recurring` is present. `drain` skips past delays, retry backoffs and claim-gate
  deferrals in simulated time. `advanceClock` also fires recurring schedules that became due. Both move the node's
  lease with the clock, so the node is never fenced.
- **`VardeTester` bean.** Inject it to call `drain`, `drainOnly`, `claimOnly`, `deliverTwice`, `pushed`,
  `assertPushed`, `assertNothingPushed`, `awaitIdle`, `advanceClock` and `reset`.
- **Embedded Postgres when nothing else is configured.** If the test has no `DataSource` bean, no
  `JdbcConnectionDetails` (for example a Testcontainers `@ServiceConnection`), and no `spring.datasource.url`, it gets
  an embedded database that lives as long as the cached context. Disable it with `@VardeTest(embeddedPostgres = false)`.
- **Fast test defaults.** `varde.heartbeat-interval=200ms` and `varde.node-lease=2s`
  take precedence over `application.yml`, but `@SpringBootTest(properties = ...)`, `@TestPropertySource`, system
  properties and environment variables still override them.
- **Reset after each test.** `VardeTester.reset()` runs after every test method (turn it off with
  `@VardeTest(resetAfterEach = false)`). It holds all topics and waits for in-flight work to finish. It then moves the
  clock back to real time under the heartbeat lock, recomputes `varde.schedule` next-fire times, and deletes every
  row in `run_queue`, `dead_letter`, and `task_outcome`. Paused topics are resumed. Topic and node rows
  are kept. Captured pushes and `deliverTwice` settings are cleared, and topic holds are released. Test methods, and
  test classes with the same configuration, therefore share one Spring context without leaking state into each other.
  Your own tables are not touched.

### Race-free assertions with manual processing

By default, workers claim tasks in the background just as in production. A check made right after `drainOnly` returns or a
hold is released (for example "this downstream task is still queued", or "nothing ran") then races those workers. It
usually passes on a fast laptop and fails on a busy CI runner. Manual processing removes the race. Every topic is
held, so workers only claim tasks inside `drain` (which then behaves like `drainOnly`), `drainOnly`, or an open
`claimOnly` hold. Every topic is held again as soon as those return:

```java
@RegisterExtension
final VardeExtension ext = VardeExtension.create().manualProcessing().configure(...);

// or, for Spring Boot tests:
@SpringBootTest
@VardeTest(processing = VardeTest.Processing.MANUAL)
```

```java
varde.push(OrdersHandler.class, "o-1", order);
assertThat(admin.stats(OrdersHandler.class).ready()).isEqualTo(1);    // nothing can have claimed it
tester.drain(OrdersHandler.class);                                    // runs ORDERS only
assertThat(admin.stats(ShipmentsHandler.class).ready()).isEqualTo(1); // the downstream push is still queued
tester.drain(ShipmentsHandler.class);
```

Pushes, admin actions and housekeeping still run, so delayed tasks whose real time has passed still become ready;
only claiming waits for the test. `VardeTester.setManualProcessing(boolean)` switches the mode at runtime. Keep the
default mode for tests that check background behaviour itself (cross-node wake-ups, polling, lease expiry), and in
those tests wait for an outcome instead of sleeping for a fixed time.

Recurring schedules also fire on real time, so a schedule with a very short interval can still push a task while
`reset()` runs. Prefer intervals of minutes or longer and drive them with `advanceClock`.
`examples/quickstart/src/test/java/com/example/quickstart/QuickstartTest.java` shows the whole setup.

## Spring Boot Configuration (`varde.*`)

| Property | Default | Description |
|---|---|---|
| `varde.enabled` | `true` | Enable Varde auto-configuration |
| `varde.auto-start` | `true` | Auto-start workers, scheduler, and UI via `SmartLifecycle` |
| `varde.node-name` | hostname + PID | Identifier recorded in `varde.node` |
| `varde.schema` | `varde` | Postgres schema holding Varde's tables; engines with different schemas share a database without seeing each other (see below) |
| `varde.migrate-schema` | `true` | Apply built-in SQL schema on startup (`false` for Flyway/Liquibase; use `SchemaMigrator.FLYWAY_LOCATION` or `SchemaMigrator.LIQUIBASE_CHANGELOG`) |
| `varde.synchronous-commit` | `true` | Default Postgres `synchronous_commit` for Varde-owned transactions (`false` sets `SET LOCAL synchronous_commit = off` for higher async-WAL throughput; overridable per topic) |
| `varde.listen-notifications` | `true` | Cross-node debounced `LISTEN/NOTIFY` wake-ups |
| `varde.dedicated-heartbeat-pool` | `true` | Isolate heartbeats on a dedicated 2-connection Hikari pool |
| `varde.heartbeat-interval` | `5s` | Node lease renewal & orphan reconciliation interval |
| `varde.node-lease` | `30s` | Lease TTL before another node reclaims active tasks |
| `varde.node-retention` | `7d` | How long stopped/expired `varde.node` rows are kept before housekeeping deletes them (rows referenced by a claimed task are kept) |
| `varde.shutdown-drain-timeout` | `30s` | Graceful drain window for in-flight handlers on shutdown |
| `varde.max-db-in-flight` | `16` | Max concurrent worker DB operations |
| `varde.max-payload-bytes` | `0` | Max encoded payload size in bytes on push (`0` = unlimited) |
| `varde.mdc-headers` | `[]` | SLF4J MDC keys propagated across task hops via `system_meta` (headers stay untouched) |
| `varde.processing.enabled` | `true` | Set `false` for push-only pods (no local workers or `LISTEN` connection) |
| `varde.processing.include` / `exclude` | `[]` | Topic names or `*` globs processed by this deployment (`exclude` wins; unmatched fails fast) |
| `varde.defaults.*` | unset | Global topic option defaults applied before each handler's `configure(...)` hook |
| `varde.topics.<name>.*` | unset | Per-topic overrides (`concurrency`, `batch-size`, `ordering`, `poll-interval`, `listening-poll-interval`, `batch-deadline`, `retry.*`, `retention.*`; unknown topic fails fast) |
| `varde.feed.defaults.*` / `varde.feed.feeds.<name>.*` | unset | Global feed defaults and per-feed overrides (`page-size`, `poll-interval`, `concurrency`, `poison-policy`, `start-paused`; unknown feed fails fast) |
| `varde.flow.defaults.*` / `varde.flow.workflows.<name>.*` | unset | Global workflow defaults and per-workflow overrides (`concurrency`, `activation-deadline`, `retention`, `version`, `key-uniqueness`, `retry.*`; unknown workflow fails fast) |
| `varde.admin.enabled` | `false` | Expose `VardeAdminController` on the app's own Spring MVC container (inherits app security) |
| `varde.admin.path` | `/varde/admin` | Base path for `VardeAdminController` (Actuator endpoint `/actuator/varde` is also registered when `spring-boot-actuator` is present) |
| `varde.metrics.queue-gauges-enabled` | `true` | Expose cached per-topic queue depth and `oldest.ready`/`oldest.failing` gauges |
| `varde.metrics.queue-refresh-interval` | `10s` | Minimum interval between DB snapshots backing queue gauges |
| `varde.recurring.enabled` | `true` | Auto-configure `VardeScheduler` when `varde-recurring` is on classpath |
| `varde.recurring.migrate-schema` | inherits `varde.migrate-schema` | Auto-migrate `varde.schedule` table |
| `varde.recurring.prune-unregistered` | `false` | Delete DB schedules not present as Spring `RecurringSchedule` beans |
| `varde.feed.enabled` | `true` | Auto-configure `VardeFeeds` (plus Micrometer feed gauges & Actuator health) when `varde-feed` is on classpath |
| `varde.feed.auto-start` | `true` | Automatically start feed polling on `Varde.start()` (set `false` to start manually via `VardeFeeds.start()`) |
| `varde.feed.migrate-schema` | inherits `varde.migrate-schema` | Auto-migrate the `varde.feed*` tables |
| `varde.feed.keeper-interval` | `1m` | How often to seed poll tasks for newly discovered partitions and delete published events past their retention |
| `varde.ui.enabled` | `false` | Enable JDK 25 virtual-thread admin UI server (`varde-ui`) |
| `varde.ui.host` / `varde.ui.port` | `127.0.0.1` / `8085` | Bind host & port (non-loopback requires `bearer-token` or custom authorizer) |
| `varde.ui.bearer-token` | unset | Constant-time Bearer token enforced on all `/api/*` reads and writes |
| `varde.crypto.keks.<id>` | unset | Base64 32-byte KEKs; setting one auto-configures `KeyWrapper`, `PostgresKeyStore`, and `VardeCrypto` |
| `varde.crypto.active-kek-id` | the only KEK | KEK that wraps new subject keys (required with more than one) |
| `varde.crypto.subject-hash-key` | unset | Base64 key (>= 32 bytes) hashing subject ids; required for `PostgresKeyStore` |
| `varde.crypto.on-shredded` | `cancel` | `cancel` or `dead-letter` tasks whose subject has been shredded |
| `varde.crypto.migrate-schema` | inherits `varde.migrate-schema` | Auto-create the `varde.crypto_key` table |
| `varde.crypto.enabled` | `true` | Set `false` to skip the crypto auto-configuration |

## Several Queues in One Database (`schema`)

`Varde.builder(ds).schema("orders_q")` (or `varde.schema=orders_q` in Spring) puts every Varde table, sequence and
view in that schema instead of `varde`. The name is applied in one place: the engine rewrites `varde.` in its
statements as they go to the driver, so there is nothing to configure per statement. Two engines with different
schemas in one database are fully isolated. They have separate tables, separate advisory locks (the lock class is
salted with a hash of the schema name), and separate `LISTEN/NOTIFY` channels (`<schema>_ready`), so neither one
claims, wakes, fences or housekeeps the other's tasks. `varde-recurring`, `varde-feed`, `varde-flow`, and `varde-ui` follow the engine's schema.
The Spring starter passes it to `varde-crypto` too; in plain Java, pass it to `PostgresKeyStore` and
`PostgresKeyStore.migrate`.

With `migrate-schema=true` Varde creates the schema on startup. To migrate it yourself, use
`SchemaMigrator.script(SqlSchema.of("orders_q"))` for the rendered DDL. The bundled Flyway scripts name `varde`
directly, so applying them through Flyway as they are only works for the default schema.

## Retention & JDBC Settings

`varde.task_outcome` is a plain indexed table pruned by housekeeping according to each topic's `Retention` policy (no
DDL or partition management is required, so DML-only DB roles work out of the box).

Varde runs a small, fixed set of statements, so pgjdbc's server-side prepared statements suit it. Keep them on: leave
`prepareThreshold` at its default of `5` (or anything above `0`) and leave `preparedStatementCacheQueries` at `256` or
more. Lowering `prepareThreshold` to `1` made no measurable difference in our runs. Postgres still builds five custom
plans for each prepared statement before it considers a generic one, so the planning count per connection barely
changes. Behind PgBouncer in transaction mode, server-side prepared statements need PgBouncer 1.21+ with
`max_prepared_statements` set. On older versions set `prepareThreshold=0`.

`varde-bench` takes `--prepare-threshold=<n>` to compare settings.

## Modules

- `varde-bom` — Maven Bill of Materials aligning all Varde module versions.
- `varde-core` — Public API, Postgres DDL schema, Java + plain-SQL state machine, virtual-thread engine, `TopicExtension`, `VardeObserver` + `system_meta` tracing, and optional Jackson 3 `TypeRef<T>` codec.
- `varde-micrometer` — Micrometer task counters and timers (`MicrometerVardeObserver`), Observation tracing continued from push to execution (`ObservationVardeObserver`), and queue-depth gauges (`VardeQueueMetrics`), usable without Spring: `Varde.builder(ds).observer(new MicrometerVardeObserver(registry))`, then `new VardeQueueMetrics(varde, Duration.ofSeconds(10)).bindTo(registry)`.
- `varde-spring-boot-starter` — Spring Boot 4 auto-configuration (`varde.*`), `@Transactional` push binding, Jackson 3 wiring, dedicated 2-connection Hikari heartbeat pool, Micrometer metrics (`varde-micrometer`, registered when Micrometer is on the classpath), Actuator `VardeHealthIndicator`, optional `varde-recurring`/`varde-feed`/`varde-ui`/`varde-crypto` auto-wiring, and `SmartLifecycle`.
- `varde-junit` — Zero-config embedded Postgres JUnit 6 extension (`VardeExtension`, or `VardeExtension.withDataSource(...)` for an existing database) with a pre-migrated template DB and movable DB clock; `VardeTester` (`ext.tester()`) for `drain` across delays and backoffs, `claimOnly` / `drainOnly` one pipeline hop at a time, `deliverTwice` idempotency checks, and assertions on pushed tasks, `advanceClock`, and `reset()`; `@VardeTest` for Spring Boot tests (provided by the starter, active when `varde-junit` is on the test classpath); and `TestTask` for testing handlers and pipeline steps without a database.
- `varde-crypto` — Envelope-level AES-256-GCM encryption (KEK-wrapped DEKs, hashed subject IDs, payload + headers + raw identifier), per-subject shreddable HMAC-SHA256 identifier tokenization, error PII scrubbing, GDPR crypto-shredding, and decrypting wrappers for single-task and batch handlers.
- `varde-recurring` — SQL-native cron (Vixie OR + DST-aware) & fixed-rate schedules backed by `varde.schedule` and `FOR UPDATE SKIP LOCKED` with per-row savepoint isolation.
- `varde-feed` — Durable feed reading and publishing (`varde-feed`, `varde-feed-web`, `varde-feed-kafka`, `varde-feed-rabbitmq`, `varde-feed-sqs`, `varde-feed-test` under `varde-feed-parent`): `CursorSource` / `AckSource` / `LiveSource` SPI, `FeedHandler` beans with fast in-memory `accept(...)`, atomic DB writes and task pushes through `FeedContext` in `onEntry` / `onPage`, Atom/RSS/JSON Feed/JSON-Seq/NDJSON/SSE/HTTP-API/JDBC/Kafka/RabbitMQ/SQS sources, `PublishedFeed` with `KafkaSink`, `AtomFormat` and `JsonFeedFormat`, and TCK test doubles.
- `varde-flow` — Durable workflows: `WorkflowHandler` classes replayed from a fenced journal, with steps, `flow.use(service)` proxies, sagas/compensations, child workflows, parallel branches, exactly-once `transact`, durable timers, signals and composite waits, deterministic time and randomness, live state, business-key uniqueness and `FlowTester`.
- `varde-resilience` — Ready-made `TopicExtension`s: `RateLimit`, a token bucket in front of the claim, per node or split across the live nodes; and `CircuitBreaker`, which stops claiming while a dependency keeps failing.
- `varde-ui` — Zero-dependency JDK 25 virtual-thread admin HTTP API and web dashboard (strict CSP, Host/Origin/CSRF checks; queued tasks, dead letters, outcomes, search, nodes, and every `VardeAdmin` action above).
- `varde-bench` — End-to-end Postgres 17 benchmark harness (`FIFO`, 64-shard `SINGULAR`, `COALESCE`, WAL/task, and `LISTEN/NOTIFY` vs polling wake-up latency), plus a sustained-load mode that reports per-task database cost.
- `examples/quickstart` — Standalone Spring Boot 4 quickstart app importing `varde-bom`.

## Build, Test & Benchmark

```bash
mvn install
mvn verify -f examples/quickstart
mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"
```

Surefire sizes the test JVM for two CPUs by default (`-XX:ActiveProcessorCount=2`, override with `-Dvarde.test.cpus=N`)
so normal local runs see the same thread-pool and virtual-thread carrier contention as GitHub Actions runners. To run
the full local equivalent of CI before pushing (all modules, standalone examples, 1-CPU stress repeats on changed and
affected harness tests, and an extended `SqlStateMachineRandomTest` soak when `varde-core` changes):

```bash
scripts/ci-local.sh                  # local equivalent of build.yml + core soak
scripts/ci-local.sh --runs 10        # match PR CI's 10 stress iterations
scripts/ci-local.sh --docker         # run inside a 2-CPU Linux JDK 25 container for OS/clock parity
```

For targeted flake hunting under 1-CPU starvation:

```bash
scripts/flake-hunt.sh 10 varde-junit 'VardeTesterTest,AdminBulkSelectorTest'  # runs, modules, optional -Dtest filter
FLAKE_HUNT_HOGS=$(sysctl -n hw.ncpu) scripts/flake-hunt.sh 5 varde-junit       # macOS: add busy loops on every core
```

The `stress` Maven profile narrows `-XX:ActiveProcessorCount` to `1`. On Linux `scripts/flake-hunt.sh` also pins Maven,
the test JVM and embedded Postgres to one core with `taskset`. Every pull request runs `scripts/stress-targets.sh` to
stress-repeat changed test classes (plus core harness tests when `varde-core`, `varde-junit` or
`varde-spring-boot-starter` production code changes) 10 times, and runs a 25-seed × 2,000-step
`SqlStateMachineRandomTest` soak when `varde-core` changes. The manual `flake-hunt` workflow runs whole modules under
the same conditions.

`--scenario=<name>` picks a preset, and flags given after it override the preset's values:

| Scenario | What it runs |
|---|---|
| `matrix` (default) | The short end-to-end matrix above on fresh embedded databases |
| `cost` | A fixed 20,000-task mix (FIFO, retries, `SINGULAR`, `COALESCE`, fan-in batches). It reports WAL record bytes, round trips, statements, commits, index inserts and buffers per task and per claim. These numbers don't depend on the hardware |
| `singular-sweep` | `SINGULAR` claim cost while 64, 1k or 10k tasks are running, over 100 to 100k keys (`--sweep-active`, `--sweep-keys`). It reports buffers and time per claim for each cell, and how much they grow from the fewest to the most running tasks |
| `smoke`, `sustained` | 30 s at 200/s, and 10 min at 1,000/s with 2 nodes |
| `ramp` | Starts at 250/s and adds 250/s every 5 min (`--ramp-step`, `--ramp-every`). It stops when p99 passes `--ramp-max-p99` (1 s), when the ready backlog grows for three steps in a row, or when the producer can't keep up. The knee is the last step with p99 under the limit, under 2 s of backlog and every task pushed |
| `soak-1h`, `soak-24h` | Fixed-rate load after 2 min of warmup. Set `--rate` to a share of the measured knee |
| `backlog`, `backlog-10m` | Seed 1M or 10M ready tasks (`--seed-ready`), then drain them with 4 nodes at `--rate=0` |
| `backlog-live` | Seed 2M ready tasks, then keep pushing 500/s for 30 min while 4 nodes drain |
| `retry-heavy` | 1 h where 19% of tasks fail their first attempt and 1% fail twice and go to dead letters on the third attempt (`--retry-share`, `--dead-letter-share`). Set `--rate` to half the knee |
| `contention` | 10 min at 1,000/s on one node. Repeat with `--nodes=2`, `4` and `8` to see whether more nodes raise the cost per claim |
| `rtt` | 15 min at 500/s with 1 ms added to every round trip. Repeat with `--simulated-rtt-ms=0` and `5` |

Load scenarios take `--singular-share` (default 0.3) and `--retry-share` (0.02) to change the mix. `--listen=false` makes
the workers poll instead of holding a `LISTEN` connection. Behind a transaction-mode pooler, compare a run with
`--listen=false` against one without it.

Load scenarios record push-to-start latency in an HdrHistogram. The latency is measured from the intended push time,
so a stalled producer doesn't hide queueing delay. Every `--sample-interval`, they also sample queue depth, throughput,
p50/p99/max latency, `run_queue` size, dead tuples, autovacuums, WAL and checkpoints. `--out=<dir>` writes a result
bundle with `meta.json`, `fingerprint.json` (CPU, memory, OS, JVM, Postgres version and settings), `summary.json`,
`series.jsonl` and `statements.jsonl`. `--json-out=<file>` still writes the single summary file.
[`docs/benchmark-report.html`](docs/benchmark-report.html) has the latest recorded run.

Point the harness at a real server with `--jdbc-url`, `--user` and `--password`. It drops and recreates the `varde`
schema, so it refuses any database whose name doesn't contain `bench` unless you pass `--allow-any-database`. It
enables `pg_walinspect`, and uses `pg_stat_statements` when the server preloads it. To put producers and workers on
separate machines, start `--role=producer` with a `--run-id`, then start one or more `--role=worker --run-id=<same>`.
They coordinate through a `varde_bench.control` table. `varde-bench merge --out=<dir> <producer> <worker>...`
combines their bundles. `--max-load=<n>` refuses to start when the host's load average is above `n`.

`scripts/bench-ab.sh` checks a core change for regressions in database cost. It builds `varde-core` at a base ref and
from your working tree, runs the `cost` scenario with the same harness on one Postgres, alternating A B / B A, and
prints a comparison table. A metric counts as worse only when it moves by more than both its threshold and twice the
spread between runs of the same side. If a breaking API change keeps the harness from compiling against the base, the
base runs its own harness and the table says so:

```bash
scripts/bench-ab.sh origin/main                   # main vs your working tree (starts a postgres:17 container)
scripts/bench-ab.sh --runs=5 --fail main HEAD     # two refs, exit 1 on a regression
scripts/bench-ab.sh --runs=3 HEAD HEAD            # A/A: how noisy is this machine?
scripts/bench-ab.sh --scenario=singular-sweep --arg=--sweep-active=64,10k origin/main
```

`SqlStateMachineRandomTest` (in `varde-junit`) runs seeded random sequences of every state-machine operation
(push in all insertion modes, claim, complete, fail, later, filter, cancel, cancel-pending, revive, discard, run-now,
reschedule, reprioritize, replay, selector-based bulk admin mutations, housekeeping, node loss, pause/resume, and
stale-token probes) against a small in-memory reference model, and compares every `run_queue`, `dead_letter`,
`task_outcome`, and node row after each step. CI runs 16 fixed seeds (300 steps each); the nightly workflow runs 200
fresh seeds of 2,000 steps. To replay or extend a run locally:

```bash
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=count:50 -Dvarde.random.steps=2000
mvn -pl varde-junit test -Dtest=SqlStateMachineRandomTest -Dvarde.random.seeds=<seed> -Dvarde.random.steps=<step>
```

[`model/Shards.tla`](model/README.md) is a TLA+ model of the sharded `SINGULAR` claim protocol under
`READ COMMITTED`, checked with TLC in CI whenever the model or its workflow changes, and weekly. It checks that at most
one task per identifier runs, that claims keep the documented order, that no task is lost, and that nothing is
wedged once pushing stops.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
