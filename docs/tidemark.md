# Tidemark (`varde-tidemark`)

[Tidemark](https://github.com/khopland/tidemark) reads external feeds and publishes feeds in
Postgres. When Varde and Tidemark share the same Postgres database, `varde-tidemark` removes the
connection-wiring and `afterCommit` boilerplate between them:

- **Feeds that push tasks:** `VardeFeedExtension` exposes a page-batched `VardeFeedTasks` and an
  immediate `Varde.Pusher` on every `FeedContext`, and `VardeTaskSink` plugs straight into
  `FeedSpec.to(...)` or `FeedPublication.to(...)`.
- **Feeds that wake waiting tasks:** `VardeSignalSink` delivers Varde signals (`Decision.waitFor`)
  atomically with the feed cursor.
- **Tasks that publish events:** `VardePublishedFeeds` bridges Tidemark's optional
  `tidemark-publish` `TransactionBinding` with Varde's `TopicScope`, so `orderEvents.append(...)`
  inside a handler commits with the task's completion and wakes Tidemark readers only after commit.
- **Spring Boot:** auto-configures `VardeFeedExtension` and (when `tidemark-publish` and
  `tidemark-spring-boot-starter` are present) the composed `TransactionBinding` with no extra beans.

## Dependency

Import `varde-bom` (and `tidemark-bom`) and add `varde-tidemark`:

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-tidemark</artifactId>
</dependency>
```

`tidemark-publish` and Spring Boot are optional: feed-only applications never pull in publishing
tables or Spring dependencies.

## Pushing tasks from a feed

### Batched per page with `VardeFeedExtension` and `VardeFeedTasks`

Register `VardeTidemark.extension(varde)` on `Feeds.Builder` (or let Spring Boot register it for
you). Every `FeedContext` then provides `VardeFeedTasks` and `Varde.Pusher`:

```java
Feeds feeds = Feeds.builder(dataSource)
    .extension(VardeTidemark.extension(varde))
    .spec(FeedSpec.named("releases")
        .from(source)
        .forEach((entry, ctx) -> {
            VardeFeedTasks tasks = ctx.get(VardeFeedTasks.class);
            Release release = entry.value();
            tasks.draft(IMPORT_RELEASE, release.id(), release, d -> d.dedupKey("rel:" + release.id()));
        }))
    .build();
```

`VardeFeedTasks` stages `push`, `pushAll`, `replace`, `coalesce`, `draft`, `cancelPending`, and
`signal` onto `ctx.beforeCommit(...)`:

- No database connection is acquired while the handler runs.
- Consecutive pushes to the same topic are grouped into a single batched `pushAll` call per topic
  inside the page's commit transaction, while preserving order around `cancelPending` and `signal`.
- `ctx.afterCommit(pusher::afterCommit)` is registered once per flush, so Varde workers wake
  immediately after commit and never for rolled-back pages, bisected failures, or `dryRunRollback`.

When a handler needs immediate `PushResult`s, counts from `cancelPending`/`signal`, or `Batches`,
ask `FeedContext` for `Varde.Pusher` instead:

```java
Varde.Pusher pusher = ctx.get(Varde.Pusher.class);
PushResult pushed = pusher.push(IMPORT_RELEASE, release.id(), release);
```

Without `VardeFeedExtension`, `VardeTidemark.tasks(varde, ctx)` and
`VardeTidemark.pusher(varde, ctx)` create the same helpers directly.

### Declarative sinks with `VardeTaskSink`

For feeds whose only job is to enqueue tasks, pass a `VardeTaskSink` (a Tidemark
`TransactionalSink`) to `FeedSpec.to(...)` or `FeedPublication.to(...)`:

```java
// Uses event.key() (falling back to event.id()) as identifier and event.value() as payload
FeedSpec<Order> orders = FeedSpec.named("orders")
    .from(source)
    .keyBy(e -> e.value().id())
    .to(VardeTidemark.taskSink(varde, PROCESS_ORDER));

// Custom identifier and payload extractors
FeedSpec<RawOrder> rawOrders = FeedSpec.named("raw-orders")
    .from(rawSource)
    .to(VardeTidemark.taskSink(varde, PROCESS_ORDER,
        e -> e.value().id(),
        e -> toOrder(e.value())));

// Full TaskDraft control (returning null skips an event)
FeedSpec<Order> filtered = FeedSpec.named("filtered-orders")
    .from(source)
    .to(VardeTidemark.taskSink(varde, event ->
        event.value().active()
            ? TaskDraft.builder(PROCESS_ORDER, event.value().id())
                .payload(event.value())
                .dedupKey("order:" + event.value().id())
                .build()
            : null));

// Fan one event out to multiple topics atomically
FeedSpec<Order> fanOut = FeedSpec.named("fanout-orders")
    .from(source)
    .to(VardeTidemark.multiTaskSink(varde, event -> List.of(
        TaskDraft.of(PROCESS_ORDER, event.value().id(), event.value()),
        TaskDraft.of(AUDIT_ORDER, event.value().id(), event.value())
    )));
```

`VardeTaskSink` also works as a relay sink on a `PublishedFeed` (`FeedPublication.of(OrderEvents.class).to("varde", VardeTidemark.taskSink(varde, PROCESS_ORDER))`).

## Delivering signals from a feed

To wake Varde tasks waiting on a `SignalRef` (`Decision.waitFor(...)`) from a Tidemark feed, use
`VardeTidemark.signalSink(...)`:

```java
FeedSpec<PaymentEvent> payments = FeedSpec.named("payments")
    .from(paymentSource)
    .to(VardeTidemark.signalSink(varde, PAYMENT_RECEIVED,
        e -> e.value().orderId(),
        e -> e.value().receipt()));
```

Events whose extracted identifier is `null` or blank are skipped. For a value-less
`SignalRef<Void>`, omit the value extractor:
`VardeTidemark.signalSink(varde, ORDER_CANCELLED, e -> e.value().orderId())`.

## Appending to a `PublishedFeed` from a task

When `io.github.khopland.tidemark:tidemark-publish` is on the classpath, configure
`PublishedFeeds.Builder.transactions(...)` with `VardePublishedFeeds.transactionBinding(varde)`:

```java
PublishedFeeds published = PublishedFeeds.builder(dataSource)
    .transactions(VardePublishedFeeds.transactionBinding(varde))
    .publish(FeedPublication.of(OrderEvents.class).to("kafka", kafkaSink))
    .build();
```

Inside any `TopicHandler` of that `varde` instance, call your `PublishedFeed` directly (including
custom default methods and `appendAll`):

```java
@Override
public Decision handle(Task<Order> task) {
    ship(task.payload());
    orderEvents.append(task.identifier(), new OrderShipped(task.identifier()));
    return Decision.success();
}
```

- On `Decision.success()` (or `task.saveCursor(...)`), the event is appended in Varde's completion
  transaction and Tidemark's readers are woken only once that transaction commits.
- On `Decision.retry(...)`, `Decision.deadLetter(...)`, an exception, or a rolled-back completion
  transaction, nothing is appended and no reader is woken.
- Outside a task handler, `orderEvents.append(...)` commits immediately (or joins the delegate
  `TransactionBinding`, such as Spring's `@Transactional`).
- Inside a raw `task.onCommit(conn -> ...)` hook, staging throws an `IllegalStateException`; use
  `orderEvents.on(conn).append(...)` there instead (or wrap the hook with
  `VardeCommitTransaction.bind(...)` in Spring).

In a `BatchTopicHandler` or on a thread without `TopicScope`, bind a specific task explicitly:

```java
VardePublishedFeeds.onCommit(task, orderEvents).append(task.identifier(), event);
```

## Spring Boot

When `varde-spring-boot-starter`, `tidemark-spring-boot-starter`, and `varde-tidemark` are all on
the classpath, `VardeTidemarkAutoConfiguration` wires both directions automatically:

1. Exposes a `VardeFeedExtension` bean, which Tidemark picks up for every `FeedSpec`.
2. When `tidemark-publish` is also present, exposes a `TransactionBinding` bean that tries
   Tidemark's `SpringTransactionBinding` first (so `@Transactional` methods, handlers calling
   `task.complete()`, and `VardeCommitTransaction.bind(...)` all join the active Spring transaction)
   and otherwise stages onto the active Varde `TopicScope` task.

Disable auto-configuration by declaring your own `VardeFeedExtension` or `TransactionBinding` bean,
or with `tidemark.enabled=false` / `varde.enabled=false`.
