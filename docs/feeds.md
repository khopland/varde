# Feeds (`varde-feed`)

Varde can read an external stream or queue, and [publish feeds of your own](#publishing-a-feed).

## Reading a feed

A feed's position is stored in Postgres and moves in the same transaction as your writes and pushes.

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
```

The starter registers `FeedHandler` beans and gives you a `VardeFeeds` bean. Without Spring:

```java
VardeFeeds feeds = VardeFeeds.of(new ReleasesFeed());
Varde varde = Varde.builder(dataSource).configure(feeds).handler(new ReleasesHandler()).build();
```

## The handler

| Method | Purpose |
|---|---|
| `source()` | What to read; call `.map(...)` on a `CursorSource` or `AckSource` to transform entries without losing source capabilities |
| `onEntry`, `onPage` | Handle one entry or a whole page, with `ctx.connection()` for SQL and `ctx.push(...)` for tasks |
| `accept`, `filterPage` | Drop entries in memory before database work; override `filterPage` when filtering needs the whole page at once |
| `dedupKey` | Skip entries already seen, either permanently across pages (`DedupScope.PERSISTENT`, default, kept for `dedupRetention`) or per backward pass (`DedupScope.RUN`, crash-safe in Postgres and cleared when the pass completes) |
| `direction` | `FORWARD` (default), `FORWARD_ONCE`, `BACKWARD` (continuous: each poll scans newest-to-oldest down to the previous high-water mark), `BACKWARD_ONCE` (one-shot backward pass), or `BACKWARD_THEN_FORWARD`; backward modes need a `ReverseCursorSource` |
| `stopWhen` | End the pass at the first matching entry |
| `onDeadLetter` | Handle a skipped poison entry on a `CursorSource` inside the commit transaction, after its savepoint rolls back |
| `stopOnError` | Return `true` to pause the failing partition automatically instead of retrying |
| `configure` | `pageSize` (100), `pollInterval` (5 s), `concurrency` (4), `poisonPolicy`, `startPaused`, `dedupRetention` (90 days), `dedupScope`, `healthOnError`, `healthGracePeriod`, `healthOnPause` (`IGNORE`), `pauseGracePeriod` (`0s`), `maxConsecutiveFailures`, `retryPolicy` |

While `onEntry`, `onPage`, or `onDeadLetter` runs, Varde sets SLF4J MDC keys `varde.feed` and `varde.partition`, plus
`varde.replay` with the replay id during a replay poll, and restores the previous values afterward.

## Sources

| Module | Sources |
|---|---|
| `varde-feed` | `SqlFeeds` (a database table; implements `ReverseCursorSource`) |
| `varde-feed-web` | `WebFeeds`: Atom, RFC 5005 archive Atom (`atomArchive`), sequence-paged published feeds (`publishedFeed`), RSS, JSON Feed, JSON text sequences, NDJSON, server-sent events and HTTP APIs |
| `varde-feed-kafka` | `KafkaFeeds` (implements `ReverseCursorSource`) |
| `varde-feed-nats` | `NatsFeeds` over NATS JetStream (implements `ReverseCursorSource`) |
| `varde-feed-rabbitmq` | `RabbitFeeds` |
| `varde-feed-sqs` | `SqsFeeds` |
| `varde-feed-test` | `MemoryFeed`, `MemoryQueue`, `MemoryPubSub` and test kits for your own sources |

Write your own by implementing one of these:

- **`CursorSource`** can seek and replay. The cursor is stored with your writes. Under `PoisonPolicy.DEAD_LETTER`, or
  when an operator calls `skipFailing`, a failing page falls back to per-entry savepoints so poison entries roll back,
  invoke `onDeadLetter`, and let the rest of the page commit.
- **`AckSource`** is for brokers. Messages are acknowledged after Postgres commits, so they can arrive twice but are never
  lost. A message that keeps failing stops its partition by default until you deploy a fix or call `skipFailing`.
  `PoisonPolicy.DEAD_LETTER` rejects it and moves on; use that only if you can do without the message or the broker keeps
  rejected ones. SQS doesn't: a rejected message is deleted, unless you build the source with `leaveRejectedToRedrive()` and
  the queue has a redrive policy.
- **`LiveSource`** pushes entries as they happen.

To reshape entries before they reach a handler, call `source.map(mapper)` on any `CursorSource` or `AckSource` (pass a
second `cursorOf` function on a `Bounded` cursor source to keep replay support).

### Web feeds

A source reads only from the address you give it. It follows redirects itself, at most five and never from HTTPS to HTTP, and
leaves out the headers you configured, such as `Authorization`, once a redirect leads to another host. For that reason it
refuses an `HttpClient` of yours that follows redirects if you also configure headers. Links to older entries are followed
only on the feed's own origin; `followOtherOrigins()` allows others, without your headers.

For rotating tokens, pass a supplier instead of a static string: `header("Authorization", () -> "Bearer " + tokens.get())`
or `headers(supplier)`. The supplier runs once per HTTP request and still follows the same-origin redirect rule.

For RFC 5005 sequential archives (`prev-archive` / `next-archive` links), use `WebFeeds.atomArchive(headUri)`. It walks
both forward and backward (`ReverseCursorSource`) and supports `SeeksToLatest` and `Bounded` replay.

For Varde-to-Varde replication over HTTP, serve a published feed with `SequenceJsonFormat.of()` and read it with
`WebFeeds.publishedFeed(endpoint, Payload.class)`. That pair supports forward and backward paging, bounds, time seek and
lag reporting.

Documents, API responses and server-sent events may each be 8 MiB, and records of a log 16 MiB. Raise it with
`maxDocumentSize`, `maxResponseSize`, `maxEventSize` or `maxRecordSize`.

### Kafka

Consumers are pooled and not shared between threads. Give your own deserializers as suppliers, so that each consumer gets its
own. Instances you pass are used by all of them at the same time, and closed with the source.

### NATS JetStream

`varde-feed-nats` reads one JetStream stream as one partition (`"0"`):

```java
JetStreamSource orders = NatsFeeds.messages(connection, "ORDERS");
Feeds.of(Feed.builder("orders", orders)
    .into(ORDERS, message -> Creation.of(message.subject(), message.dataAsString()))
    .build());
```

The cursor is the stream sequence, so it can be sought, replayed and shown as lag in the same way as a Kafka offset.
A read fetches messages by sequence; it keeps no consumer on the server and never acknowledges messages. Source backward
reads, bounds, time seek and `peekAt`/`replay` work as they do for Kafka sources. `NatsFeeds.text` decodes payloads as UTF-8;
`NatsFeeds.messages(...).map(message -> ...)` gives handlers your own type. Use `.subjectFilter("orders.>")` to read only
part of a stream; returned cursors still use the stream's sequence.

Use a stream with **Limits** retention; the source checks the policy and rejects WorkQueue and Interest streams because it
never acks. Deleted messages are skipped. Core NATS has no durable position and can only be an at-most-once `LiveSource`
wrapped in `LiveBridge`; it is not a `CursorSource`.

### Database tables

`SqlFeeds.table` takes a table with its schema and an alias, such as `shop.orders o`. Counting how far a feed is behind gives
up after `lagTimeout` (5 seconds).

## Operating feeds

`feeds.admin()` is the operator API for every feed, by name, and `feeds.of(ReleasesFeed.class)` returns the same actions
bound to one feed:

- **Control:** `pause` (with a reason), `resume`, `pollNow`, `complete`, `resetAndRestart`
- **Position:** `seek`, `seekToTime`, `resetToBeginning`, `resetToLatest`
- **Look without moving:** `peekBeginning`, `peekCurrent`, `peekLatest`, `peekAt`, `peekBackward`, `status`, `history`
- **Run again:** `replay` over a range of cursors or times, and `inject` to run entries of your own through the handler

After a seek or a reset, a `BACKWARD_THEN_FORWARD` feed reads forward from the new position; only `resetAndRestart` makes it
scan backward again. A replay waits while its feed or partition is paused.

`feeds.admin().withQueryTimeout(Duration.ofSeconds(5))` limits how long each of its statements may run, for callers such as
a dashboard that shouldn't wait on a slow database. The feed metrics and the dashboard use it.

The [dashboard](operations.md#dashboard-varde-ui) shows feeds, and [`varde.admin.enabled`](operations.md#http-endpoints)
exposes these actions over HTTP.

## Publishing a feed

A published feed goes the other way: your code appends events, and configuration decides where they go. Code that appends
only knows the feed's interface, so you can add Kafka, Atom or JSON Feed later without touching it:

```java
public interface OrderEvents extends PublishedFeed<OrderEvent> {}

@Component
public class PayOrderHandler implements TopicHandler<PayOrder> {
    private final OrderEvents orderEvents; // Varde implements it

    public PayOrderHandler(OrderEvents orderEvents) { this.orderEvents = orderEvents; }

    @Override
    public Decision handle(Task<PayOrder> task) {
        orderEvents.append(task.identifier(), new OrderEvent(task.identifier(), "PAID"));
        return Decision.success();
    }
}

// Where the events go, in one place
@Bean
FeedPublication<OrderEvent> orderEventsPublication() {
    return FeedPublication.of(OrderEvents.class, out -> out
        .to("kafka", KafkaSink.topic("orders", "kafka:9092"))               // varde-feed-kafka
        .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem)) // varde-feed-web
        .retention(Duration.ofDays(30)));                                   // default 7 days
}

private void toItem(FeedEvent<OrderEvent> event, FeedItem.Builder item) {
    item.title("Order " + event.key() + " is " + event.value().status());
}
```

With the starter, every `PublishedFeed` interface in your application's packages becomes a bean. Without Spring, or for an
interface in another package, get it from `VardeFeeds`:

```java
VardeFeeds feeds = VardeFeeds.builder()
    .publish(OrderEvents.class, out -> out.to("kafka", KafkaSink.topic("orders", "kafka:9092")))
    .build();
Varde varde = Varde.builder(dataSource)
    .configure(feeds)
    .handler(new PayOrderHandler(feeds.publisher(OrderEvents.class)))
    .build();
```

`Varde.start()` fails if you append to a feed that has no `FeedPublication`. The interface may have default methods that
call `append`. In a unit test, pass a lambda: `new PayOrderHandler((key, event) -> events.add(event))`.

### Appending

An event is stored in Postgres with the work it belongs to, and disappears if that work is rolled back:

| Where | Call | The event commits with |
|---|---|---|
| Task handler | `orderEvents.append(...)` | The task's success; a failed attempt appends nothing |
| Batch handler, or a thread the handler started | `orderEvents.from(task).append(...)` | That task |
| Workflow | `flow.transactVoid("paid", conn -> orderEvents.on(conn).append(...))` | The step, exactly once |
| `FeedHandler` | `orderEvents.on(ctx.connection()).append(...)` | The page and its cursor |
| `@Transactional` method | `orderEvents.append(...)` | The Spring transaction |
| `task.onCommit`, or your own JDBC transaction | `orderEvents.on(conn).append(...)` | That transaction |
| Anywhere else | `orderEvents.append(...)` | Nothing: it is stored at once |

A bare `append(...)` throws in workflow code, in a `FeedHandler` and in `task.onCommit`, where the event would be repeated or
lost. On a thread the handler started, Varde can't tell which task it belongs to and stores the event at once, so use
`from(task)` there.

### Sinks

`to(name, sink)` pushes every event to another system, in order and at least once. `FeedEvent.id()`, the `varde-event-id`
header in Kafka or `Nats-Msg-Id` in NATS, stays the same when an event is sent again.

`NatsSink.subject(connection, "orders.events")` publishes to JetStream. It waits for each publish acknowledgement, sets
`Nats-Msg-Id` to the event id, and adds `Varde-Feed` and `Varde-Position` headers. The stream's duplicate window must be
longer than the sink's longest retry gap, or a re-sent event after a long outage will be stored again; consumers should
also drop repeats by event id. `NatsSink.builder(connection, subject)` can derive the subject per event, write a different
body, or expect a particular stream.

Each sink is a feed of its own named `<feed>-to-<name>`, such as `order-events-to-kafka`. It has its own position, retries,
metrics and settings (`varde.feed.feeds.order-events-to-kafka.*`), and you operate it with
`feeds.sink(OrderEvents.class, "kafka")`. One that is down holds back neither your code nor the other sinks. A new sink
starts with the oldest event kept, or at the next one with `StartAt.LATEST`.

For another system, implement `FeedSink`. It has one required method, `send(List<FeedEvent<E>>)`.

### Served documents

`serve(path, format)` describes a document with the newest events, links to older ones and `ETag` support. It **opens no
endpoint**, because only your application knows who may read the feed. With Spring MVC, expose one document from a
controller, behind your own checks:

```java
@GetMapping("/feeds/orders.atom")
@PreAuthorize("hasAuthority('orders:read')")
ResponseEntity<byte[]> orders(RequestEntity<?> request) {
    return PublishedFeedEndpoints.respond(feeds, "/feeds/orders.atom", request); // feeds is the VardeFeeds bean
}
```

or all of them as routes. The routes check nothing themselves, so add a filter or cover their paths in your security
configuration:

```java
@Bean
RouterFunction<ServerResponse> feedRoutes(VardeFeeds feeds) {
    return PublishedFeedEndpoints.routes(feeds).filter((request, next) -> access.mayRead(request)
        ? next.handle(request)
        : ServerResponse.status(HttpStatus.FORBIDDEN).build());
}
```

Links in the document are made from the request's address, so behind a proxy set `server.forward-headers-strategy`. In
another web framework, call `feeds.serve(path, address, ifNoneMatch)` and write out the response. For another format,
implement `FeedFormat`; `varde-feed-web` has `AtomFormat`, `JsonFeedFormat`, and `SequenceJsonFormat`.
`SequenceJsonFormat` serves sequence-paged JSON (`?after=`, `?before=`, `?at=`, `?limit=0`) for consumers using
`WebFeeds.publishedFeed(...)`.

### Order and retention

Every sink and document sees the events in the order they were committed. An event from a slow transaction comes late, but
is never missed.

Events are deleted when their retention is over, even if a sink has not sent them. That sink then stops with an error
instead of skipping them; `resetToBeginning` lets it go on with the oldest event left.
