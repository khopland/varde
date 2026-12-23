# Feeds (`varde-feed`)

> **Experimental.** The API and behaviour of the feed modules may change in any release; see
> [experimental modules](../README.md#experimental-modules).

Varde can read an external stream or queue, and [publish feeds of your own](#publishing-a-feed).

## Reading a feed

A feed's position is stored in Postgres and moves in the same transaction as your writes and pushes.

```java
@Component
public class ReleasesFeed implements FeedHandler<FeedItem> {
    @Override
    public FeedSource source() {
        return WebFeedSource.of("https://example.com/releases.atom");
    }

    @Override
    public boolean accept(FeedItem item) {
        return item.title() != null;
    }

    @Override
    public void onEntry(FeedItem item, FeedContext ctx) {
        ctx.push(ReleasesHandler.class, item.id(), item.title());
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
| `onEntry`, `onPage` | Handle one entry or a whole page, with `ctx.connection()` for SQL and `ctx.push(...)` or `ctx.add(draft)` for tasks |
| `accept`, `filterPage` | Drop entries in memory before database work; override `filterPage` when filtering needs the whole page at once |
| `dedupKey` | Skip entries already seen, either permanently across pages (`DedupScope.PERSISTENT`, default, kept for `dedupRetention`) or per backward pass (`DedupScope.RUN`, crash-safe in Postgres and cleared when the pass completes) |
| `direction` | `FORWARD` (default), `FORWARD_ONCE`, `BACKWARD` (continuous: each poll scans newest-to-oldest down to the previous high-water mark), `BACKWARD_ONCE` (one-shot backward pass), or `BACKWARD_THEN_FORWARD`; backward modes need a `ReverseCursorSource` |
| `stopWhen` | End the pass at the first matching entry |
| `onDeadLetter` | Handle a skipped poison entry on a `CursorSource` inside the commit transaction, after its savepoint rolls back |
| `stopOnError` | Return `true` to pause the failing partition automatically instead of retrying. A poll that a [shutdown](tasks.md#shutdowns-and-outages) interrupts is no failure |
| `configure` | `pageSize` (500), `pollInterval` (5 s), `concurrency` (4), `poisonPolicy`, `startPaused`, `dedupRetention` (90 days), `dedupScope`, `healthOnError`, `healthGracePeriod`, `healthOnPause` (`IGNORE`), `pauseGracePeriod` (`0s`), `maxConsecutiveFailures`, `retryPolicy` |

A page is one transaction. The tasks it pushes go to Postgres together when the handler is done with it, and a partition
reads on, page after page, until it has caught up. Larger pages are faster, but set a smaller `pageSize` if the handler is
slow, so that transactions stay short, or if the API behind an `HttpApiSource` refuses to give 500 entries. If the handler fails and the feed can reject entries
(`PoisonPolicy.DEAD_LETTER`, an `AckSource`, or after `skipFailing`), Varde runs the page again in halves until the failing
entries are alone. The handler then sees good entries more than once, but what it wrote for them is committed once, so keep
anything else it does repeatable.

While `onEntry`, `onPage`, or `onDeadLetter` runs, Varde sets SLF4J MDC keys `varde.feed` and `varde.partition`, plus
`varde.replay` with the replay id during a replay poll, and restores the previous values afterward.

## Sources

| Module | Sources |
|---|---|
| `varde-feed` | `JdbcFeedSource` (a database table), `PartitionedSource` (partitions that come and go, each with a source of its own) |
| `varde-feed-web` | `WebFeedSource` (Atom, RSS and JSON Feed), `AtomArchiveSource` (RFC 5005 archives), `PublishedFeedSource` (another Varde's published feed), `LogSource` (NDJSON and JSON text sequences, in a file or over HTTP), `SseSource` (server-sent events) and `HttpApiSource` (any HTTP API) |
| `varde-feed-kafka` | `KafkaSource` |
| `varde-feed-rabbitmq` | `RabbitMqSource` |
| `varde-feed-sqs` | `SqsSource` |
| `varde-feed-test` | `MemoryFeed`, `MemoryQueue`, `MemoryPubSub` and test kits for your own sources |

Write your own by implementing one of these:

- **`CursorSource`** can seek and replay. The cursor is stored with your writes. Under `PoisonPolicy.DEAD_LETTER`, or
  when an operator calls `skipFailing`, poison entries roll back, invoke `onDeadLetter`, and let the rest of the page
  commit.
- **`AckSource`** is for brokers. Messages are acknowledged after Postgres commits, so they can arrive twice but are never
  lost. A message that keeps failing stops its partition by default until you deploy a fix or call `skipFailing`.
  `PoisonPolicy.DEAD_LETTER` rejects it and moves on; use that only if you can do without the message or the broker keeps
  rejected ones. SQS doesn't: a rejected message is deleted, unless the source has `leaveRejectedToRedrive(true)` and the
  queue has a redrive policy.
- **`LiveSource`** pushes entries as they happen.

A source is made with `of(...)` and changed with methods that return a new one:

```java
KafkaSource.strings("orders", "kafka:9092").maxIdleConsumers(16);
RabbitMqSource.of(connection, "orders").lanes(4).map(message -> json.readValue(message.getBody(), Order.class));
SqsSource.of(sqs, queueUrl).lanes(2).map(message -> json.readValue(message.body(), Order.class));
JdbcFeedSource.table(dataSource, "shop.orders o", "o.id", rs -> rs.getString("payload")).where("o.paid");
```

To reshape entries before they reach a handler, call `source.map(mapper)` on any `CursorSource` or `AckSource` (pass a
second `cursorOf` function on a `Bounded` cursor source to keep replay support). An entry of an `AckSource` that the mapper
can't decode is handled by the feed's `PoisonPolicy`.

To read several addresses, or tables, as one feed, give each a partition with
`PartitionedSource.of(partitions, codec, sourceOf)`. It asks for the partitions every `keeperInterval`.

### Web feeds

A source reads only from the address you give it. It follows redirects itself, at most five and never from HTTPS to HTTP, and
leaves out the headers you configured, such as `Authorization`, once a redirect leads to another host. For that reason it
refuses an `HttpClient` of yours that follows redirects if you also configure headers. Links to older entries are followed
only on the feed's own origin; `followOtherOrigins()` allows others, without your headers.

Give `HttpOption`s to a source to set headers, timeouts and limits:

```java
WebFeedSource.of("https://example.com/feed.atom",
    HttpOption.header("Authorization", () -> "Bearer " + tokens.get()), // asked for each request
    HttpOption.timeout(Duration.ofSeconds(10)));
```

The timeout, 30 seconds unless set, covers the whole request, until the body has been read. Give a source of large documents
on a slow line more. For an `SseSource` it covers the time until the answer begins.

#### Using your own HTTP client

The sources use the JDK's HTTP client. To send their requests with another, such as one that signs them, renews tokens or
is traced, give them an `HttpTransport`, which takes a request and returns the status, headers and body. The starter has one
for Spring's `RestClient`:

```java
RestClient partner = builder.requestInterceptor(oauth2Interceptor).build();
WebFeedSource.of("https://partner.example.com/feed.atom", HttpOption.transport(new RestClientTransport(partner)));
```

For any other client it is a few lines, here for OkHttp:

```java
OkHttpClient client = new OkHttpClient.Builder().followRedirects(false).addInterceptor(signer).build();
HttpTransport transport = request -> {
    Response response = client.newCall(new Request.Builder()
        .url(request.uri().toString())
        .headers(Headers.of(request.headers()))
        .build()).execute();
    return new HttpTransport.Response(response.code(), response.headers().toMultimap(), response.body().byteStream());
};
```

and for a JAX-RS `Client`, as in Quarkus:

```java
HttpTransport transport = request -> {
    Response response = client.target(request.uri()).request().headers(new MultivaluedHashMap<>(request.headers())).get();
    return new HttpTransport.Response(response.getStatus(), response.getStringHeaders(),
        response.getEntity() instanceof InputStream body ? body : InputStream.nullInputStream());
};
```

- **Turn off redirects in the client.** The source follows them itself, and uses your client only on its own origin, so that
  the credentials it adds stay there. A client that follows redirects may take them along. With Spring Boot, set
  `spring.http.clients.redirects: dont-follow`; OkHttp follows them too unless told otherwise.
- **Return the body as a stream**, without reading it first. An `SseSource` may read one that never ends.
- `HttpOption.timeout`, `maxSize` and `header` work with any client.

For RFC 5005 sequential archives (`prev-archive` / `next-archive` links), use `AtomArchiveSource.of(headUri)`. It walks
both forward and backward (`ReverseCursorSource`) and supports `SeeksToLatest` and `Bounded` replay.

For Varde-to-Varde replication over HTTP, serve a published feed with `SequenceJsonFormat.of()` and read it with
`PublishedFeedSource.of(endpoint, Payload.class)`. That pair supports forward and backward paging, bounds, time seek and
lag reporting.

`LogSource.of(ByteLog.file(path), Framing.LINES, EntryDecoder.json(Order.class))` reads an NDJSON file;
`ByteLog.http(address)` reads one over HTTP, by range.

Documents, API responses and server-sent events may each be 8 MiB, and records of a log 16 MiB. Raise it with
`HttpOption.maxSize` or `LogSource.withSizes`. `PublishedFeedSource` and `HttpApiSource` ask for a page of half as many
entries when an answer is larger.

### Kafka

A node keeps a consumer for each partition it reads, up to `maxIdleConsumers` (8), so that the next read goes on with what
Kafka has sent already. Raise it if a node reads more partitions than that. Consumers are not shared between threads, and
each gets deserializers of its own from the suppliers you pass.

### Database tables

`JdbcFeedSource.table` takes a table with its schema and an alias, such as `shop.orders o`. Counting how far a feed is behind gives
up after `lagTimeout` (5 seconds).

## Operating feeds

`feeds.of(ReleasesFeed.class)`, or `feeds.feed("releases")` by name, returns a `FeedClient` for one feed. What it does, it
does to every partition, unless you narrow it with `partition(name)`:

```java
feeds.of(ReleasesFeed.class).pause("broker maintenance", "kari");
feeds.of(ReleasesFeed.class).partition("eu").seek(Position.at(yesterday));
```

- **Control:** `pause` (with a reason), `resume`, `pollNow`, `complete`, `reset`, `clearDeduplicationKeys`, `skipFailing`
- **Position:** `seek(Position)`, where a position is `Position.BEGINNING`, `CURRENT`, `LATEST`, `Position.at(time)` or
  `Position.cursor(text)`
- **Look without moving:** `peek`, `peekBackward`, `status`, `history` (the latest 100 actions)
- **Run again:** `replay` from one position to another, `cancelReplay` and `replays`, and `inject` to run entries of your
  own through the handler

`feeds.admin().statuses()` reads the status of every feed.

After a seek or a reset, a `BACKWARD_THEN_FORWARD` feed reads forward from the new position; only `reset` makes it
scan backward again. `reset` also resumes what is paused: the feed, and each of its partitions, whether you paused it or it
stopped after an error. A replay waits while its feed or partition is paused, and
is listed for 30 days after it ended.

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
    return FeedPublication.of(OrderEvents.class)
        .to("kafka", KafkaSink.topic("orders", "kafka:9092"))               // varde-feed-kafka
        .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem)) // varde-feed-web
        .retention(Duration.ofDays(30));                                    // default 7 days
}

private FeedItem toItem(FeedEvent<OrderEvent> event, FeedItem item) {
    return item.title("Order " + event.key() + " is " + event.value().status());
}
```

With the starter, every `PublishedFeed` interface in your application's packages becomes a bean. Without Spring, or for an
interface in another package, get it from `VardeFeeds`:

```java
VardeFeeds feeds = VardeFeeds.builder()
    .publish(FeedPublication.of(OrderEvents.class).to("kafka", KafkaSink.topic("orders", "kafka:9092")))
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
| Workflow | `flow.transactVoid("paid", (conn, run, ctx) -> orderEvents.on(conn).append(...))` | The step, exactly once |
| `FeedHandler` | `orderEvents.on(ctx.connection()).append(...)` | The page and its cursor |
| `@Transactional` method | `orderEvents.append(...)` | The Spring transaction |
| `task.onCommit`, or your own JDBC transaction | `orderEvents.on(conn).append(...)` | That transaction |
| Anywhere else | `orderEvents.append(...)` | Nothing: it is stored at once |

To append many events, use `orderEvents.appendAll(events, OrderEvent::id)`, with a function that gives each its key. It
stores them with one statement, which is many times faster than one at a time.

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
implement `FeedFormat`; `varde-feed-web` has `AtomFormat`, `JsonFeedFormat`, and `SequenceJsonFormat`.
`SequenceJsonFormat` serves sequence-paged JSON (`?after=`, `?before=`, `?at=`, `?limit=0`) for consumers using
`PublishedFeedSource`.

### Order and retention

Every sink and document sees the events in the order they were committed. An event from a slow transaction comes late, but
is never missed.

Events are deleted when their retention is over, even if a sink has not sent them. That sink then stops with an error
instead of skipping them; `seek(Position.BEGINNING)` lets it go on with the oldest event left.
