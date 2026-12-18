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
| `source()` | What to read |
| `onEntry`, `onPage` | Handle one entry or a whole page, with `ctx.connection()` for SQL and `ctx.push(...)` for tasks |
| `accept` | Drop entries in memory, before any database work |
| `dedupKey` | Skip entries already seen, across pages, for `dedupRetention` after they were last seen |
| `direction` | `FORWARD` (default), `FORWARD_ONCE`, `BACKWARD` or `BACKWARD_THEN_FORWARD`; backward needs a `ReverseCursorSource` |
| `stopWhen` | End the pass at the first matching entry |
| `configure` | `pageSize` (100), `pollInterval` (5 s), `concurrency` (4), `poisonPolicy`, `startPaused`, `dedupRetention` (90 days) |

## Sources

| Module | Sources |
|---|---|
| `varde-feed` | `SqlFeeds` (a database table) |
| `varde-feed-web` | `WebFeeds`: Atom, RSS, JSON Feed, JSON text sequences, NDJSON, server-sent events and HTTP APIs |
| `varde-feed-kafka` | `KafkaFeeds` |
| `varde-feed-rabbitmq` | `RabbitFeeds` |
| `varde-feed-sqs` | `SqsFeeds` |
| `varde-feed-test` | `MemoryFeed`, `MemoryQueue`, `MemoryPubSub` and test kits for your own sources |

Write your own by implementing one of these:

- **`CursorSource`** can seek and replay. The cursor is stored with your writes.
- **`AckSource`** is for brokers. Messages are acknowledged after Postgres commits, so they can arrive twice but are never
  lost. A message that keeps failing stops its partition by default until you deploy a fix or call `skipFailing`.
  `PoisonPolicy.DEAD_LETTER` rejects it and moves on; use that only if you can do without the message or the broker keeps
  rejected ones. SQS doesn't: a rejected message is deleted, unless you build the source with `leaveRejectedToRedrive()` and
  the queue has a redrive policy.
- **`LiveSource`** pushes entries as they happen.

### Web feeds

A source reads only from the address you give it. It follows redirects itself, at most five and never from HTTPS to HTTP, and
leaves out the headers you configured, such as `Authorization`, once a redirect leads to another host. For that reason it
refuses an `HttpClient` of yours that follows redirects if you also configure headers. Links to older entries are followed
only on the feed's own origin; `followOtherOrigins()` allows others, without your headers.

Documents, API responses and server-sent events may each be 8 MiB, and records of a log 16 MiB. Raise it with
`maxDocumentSize`, `maxResponseSize`, `maxEventSize` or `maxRecordSize`.

### Kafka

Consumers are pooled and not shared between threads. Give your own deserializers as suppliers, so that each consumer gets its
own. Instances you pass are used by all of them at the same time, and closed with the source.

### Database tables

`SqlFeeds.table` takes a table with its schema and an alias, such as `shop.orders o`. Counting how far a feed is behind gives
up after `lagTimeout` (5 seconds).

## Operating feeds

`feeds.of(ReleasesFeed.class)` returns a client for one feed:

- **Control:** `pause` (with a reason), `resume`, `pollNow`, `complete`, `resetAndRestart`
- **Position:** `seek`, `seekToTime`, `resetToBeginning`, `resetToLatest`
- **Look without moving:** `peekBeginning`, `peekCurrent`, `peekLatest`, `peekAt`, `peekBackward`, `status`, `history`
- **Run again:** `replay` over a range of cursors or times, and `inject` to run entries of your own through the handler

After a seek or a reset, a `BACKWARD_THEN_FORWARD` feed reads forward from the new position; only `resetAndRestart` makes it
scan backward again. A replay waits while its feed or partition is paused.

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
header in Kafka, stays the same when an event is sent again.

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
implement `FeedFormat`; `varde-feed-web` has `AtomFormat` and `JsonFeedFormat`.

### Order and retention

Every sink and document sees the events in the order they were committed. An event from a slow transaction comes late, but
is never missed.

Events are deleted when their retention is over, even if a sink has not sent them. That sink then stops with an error
instead of skipping them; `resetToBeginning` lets it go on with the oldest event left.
