# Kotlin (`varde-kotlin`)

Varde's Java API works directly from Kotlin (`@NullMarked` JSpecify annotations give Kotlin strict
nullability). `varde-kotlin` adds a slim, idiomatic Kotlin layer on top of the `TopicRef<T>` API:

- Reified `topicRef<T>` and `signalRef<S>` factories that capture generic types without
  `kotlin-reflect`
- Coroutine handlers (`suspendHandler`, `SuspendTopicHandler`, `suspendBatchHandler`,
  `SuspendBatchTopicHandler`) running on Varde's virtual threads with cooperative cancellation
- Concise `@VardeDsl` builders for `Varde`, `TopicOptions`, `RetryPolicy`, `TaskDraft`, and
  explicit-connection pushes
- Optional Kotlin DSL extensions for `varde-pipeline` and `varde-junit` (no extra runtime
  dependencies unless you add those modules)

## Dependency

Import `varde-bom` and add `varde-kotlin`:

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-kotlin</artifactId>
</dependency>
```

Or in Gradle (Kotlin DSL):

```kotlin
implementation(platform("io.github.khopland.varde:varde-bom:<version>"))
implementation("io.github.khopland.varde:varde-kotlin")
```

When serializing Kotlin `data class` payloads with `JacksonPayloadCodecs`, add
`tools.jackson.module:jackson-module-kotlin` and register it via
`JsonMapper.builder().findAndAddModules().build()`.

## Reified `TopicRef` and `SignalRef`

`topicRef<T>` and `signalRef<S>` capture full generic type arguments via an anonymous `TypeRef<T>`
subclass so parameterized payloads such as `List<LineItem>` or `Map<String, LineItem>` round-trip
through Jackson with their element types intact:

```kotlin
import io.github.khopland.varde.kotlin.keyTopicRef
import io.github.khopland.varde.kotlin.signal
import io.github.khopland.varde.kotlin.signalRef
import io.github.khopland.varde.kotlin.topicRef

data class Order(val orderId: String, val amountCents: Int)
data class LineItem(val sku: String, val qty: Int)
data class Payment(val reference: String, val paidCents: Int)

val ORDERS = topicRef<Order>("orders")
val ORDER_ITEMS = topicRef<List<LineItem>>("order-items")
val RECALCULATE = keyTopicRef("recalculate")

val PAID = signalRef<Payment>(ORDERS, "paid")   // or ORDERS.signal<Payment>("paid")
val APPROVED = ORDERS.signal("approved")        // value-less SignalRef<Void>
```

## Coroutine handlers

Use `suspendHandler`, `suspendBatchHandler`, `SuspendTopicHandler`, or `SuspendBatchTopicHandler`
to call `suspend` functions from Varde handlers:

```kotlin
import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.kotlin.SuspendTopicHandler
import io.github.khopland.varde.kotlin.suspendHandler
import kotlinx.coroutines.async

// Inline TopicHandler<Order>
val ordersHandler = suspendHandler(ORDERS, { concurrency(8) }) { task ->
    val order = task.requirePayload()
    val inventory = async { inventoryClient.check(order) }
    val fraud = async { fraudClient.score(order) }
    if (fraud.await().blocked) {
        return@suspendHandler Decision.filtered("fraud")
    }
    inventory.await()
    Decision.next(RECEIPTS, order.orderId, Receipt(order.orderId))
}

// Class-based handler (e.g. a Spring @Component bean)
class ShipOrderHandler(
    private val shipping: ShippingClient,
) : SuspendTopicHandler<Order>() {

    override fun topic(): TopicRef<Order> = ORDERS

    override fun configure(options: TopicOptions.Builder) {
        options.concurrency(4)
    }

    override suspend fun handleSuspending(task: Task<Order>): Decision {
        shipping.dispatch(task.requirePayload())
        return Decision.success()
    }
}
```

`handleSuspending` has no `CoroutineScope`. Wrap its body in `coroutineScope { ... }` to use `async` or `launch` in it.

Batch coroutines work the same way with `suspendBatchHandler` and `SuspendBatchTopicHandler`:

```kotlin
val batchHandler = suspendBatchHandler(ORDERS, { batchSize(25) }) { tasks ->
    tasks.map { task ->
        async {
            process(task.requirePayload())
            task.id() to Decision.success()
        }
    }.awaitAll().toMap()
}
```

### Virtual threads, `TopicScope`, and cancellation

- Coroutine handlers run inside `runBlocking(context)` on Varde's virtual thread, holding no
  database connection while suspended. Suspension parks the virtual thread cleanly.
- When `executionTimeout`, `batchDeadline`, cancellation, or node shutdown interrupts the virtual
  thread, `runBlocking` cancels the coroutine tree cooperatively (`finally` blocks run) and throws
  `InterruptedException`, which Varde records as a `TaskTimeoutException`, cancellation, or shutdown
  retry.
- With the default `EmptyCoroutineContext`, coroutines stay on Varde's virtual thread so
  `TopicScope` (`Decision.next(...)`, `varde.push(...)` auto-staging), SLF4J MDC, and observer
  scopes stay bound across suspensions. If you switch dispatchers (for example via
  `withContext(Dispatchers.Default)`), stage follow-up work directly on `task` (`task.push(...)`,
  `task.draft(...)`).

## Builders, registration, and drafts

Build and configure an engine with `varde(dataSource) { ... }` or register handlers before
`varde.start()`:

```kotlin
import io.github.khopland.varde.Ordering
import io.github.khopland.varde.kotlin.deadLetterAt
import io.github.khopland.varde.kotlin.delay
import io.github.khopland.varde.kotlin.defaultOptions
import io.github.khopland.varde.kotlin.draft
import io.github.khopland.varde.kotlin.executionTimeout
import io.github.khopland.varde.kotlin.headerOrNull
import io.github.khopland.varde.kotlin.initialDelay
import io.github.khopland.varde.kotlin.notCounting
import io.github.khopland.varde.kotlin.once
import io.github.khopland.varde.kotlin.retryPolicy
import io.github.khopland.varde.kotlin.suspendTopic
import io.github.khopland.varde.kotlin.varde
import kotlin.time.Duration.Companion.seconds

val engine = varde(dataSource) {
    codecs(JacksonPayloadCodecs(mapper))
    defaultOptions {
        concurrency(4)
    }
    suspendTopic(ORDERS, {
        ordering(Ordering.SINGULAR)
        replaceable(true)
        executionTimeout(30.seconds)
        retryPolicy {
            maxAttempts(5)
            initialDelay(1.seconds)
            deadLetterAt<IllegalArgumentException>()
            notCounting<RateLimitedException>()
        }
    }) { task ->
        val chargeId = task.once<String>("charge") { payments.charge(task.requirePayload()) }
        val traceId = task.headerOrNull(TRACE_ID)
        task.draft(RECEIPTS, task.identifier(), Receipt(chargeId)) {
            delay(5.seconds)
            if (traceId != null) header(TRACE_ID, traceId)
        }
        Decision.success()
    }
}
engine.start()
```

For non-suspending handlers registered via `Varde.Builder.topic` or `Varde.register`, pass
`options = { ... }` by name to select the Kotlin receiver DSL over Java's `Consumer` overload
(or use `handler(topicHandler(TOPIC, { ... }) { ... })`).

Push drafts concisely on `Varde`, `Varde.Pusher`, `Topic`, or `Task`:

```kotlin
// Direct push (or auto-staged inside TopicScope)
varde.draft(ORDERS, "order-42", order) {
    priority(10)
    delay(30.seconds)
    header(TRACE_ID, "trace-1")
}

// Explicit JDBC transaction
dataSource.connection.use { conn ->
    conn.autoCommit = false
    val pusher = varde.on(conn)
    pusher.draft(ORDERS, "order-42", order) {
        debounce(5.seconds, 30.seconds)
    }
    conn.commit()
    pusher.afterCommit()
}
```

### Durations

The builders for `Varde`, `TopicOptions`, `RetryPolicy` and drafts, `Retention`, `task.extendDeadline` and the clock of the tests
take a `kotlin.time.Duration`, so `30.seconds` works. Each of these is an extension function that has to be imported, such as
`io.github.khopland.varde.kotlin.delay`. Everything else takes a `java.time.Duration`, such as
`Decision.later(10.minutes.toJavaDuration())`. For no limit, `Duration.INFINITE` works in the builders of `Varde`, `TopicOptions` and
`RetryPolicy`.

### Headers for all pushes

`withHeader` gives every push in its block a header, for where work comes in:

```kotlin
withHeader(HeaderKey.TENANT_ID, tenant) { orders.place(order) }
```

It is `TopicScope.callWithHeader`, whose type arguments Kotlin can't infer. The block can't suspend, and pushes in coroutines that it
starts don't get the header: set it on those drafts with `header(HeaderKey.TENANT_ID, tenant)`.

## Pipelines (`varde-pipeline`)

When `varde-pipeline` is on the classpath, `pipeline(...)` provides a Kotlin DSL for
`PipelineHandler<T>` and standalone `Pipeline<T>`, plus reified `Pipeline.Context` helpers:

```kotlin
import io.github.khopland.varde.kotlin.contextKey
import io.github.khopland.varde.kotlin.pipeline
import io.github.khopland.varde.kotlin.register
import io.github.khopland.varde.kotlin.require

val invoicesHandler = pipeline(INVOICES) {
    options {
        batchSize(50)
        concurrency(4)
    }
    skipIf("empty") { task, _ -> task.requirePayload().cents <= 0 }
    prefetch("customers") { tasks, ctx ->
        ctx.register(customers.findAll(tasks))
    }
    parallel(
        { doEach("tier") { task, ctx -> ctx.register(task, contextKey<String>("tier"), tierOf(task)) } },
        { withEach("fraud") { task, _ -> checkFraud(task) } },
    )
    sendAtEnd(AuditSender::class, "audit") { task, ctx ->
        AuditEvent(task.identifier(), ctx.require<CustomerLookup>())
    }
    onCommit("persist") { conn, task, ctx ->
        saveInvoice(conn, task.requirePayload(), ctx.require(task, contextKey<String>("tier")))
    }
}
```

Steps that call `suspend` functions are `suspendPrefetch`, `suspendWith`, `suspendWithEach` and `suspendDoEach`. The coroutine
runs as in a [coroutine handler](#virtual-threads-topicscope-and-cancellation), and the step waits for it:

```kotlin
suspendPrefetch("customers") { tasks, ctx ->
    val names = async { crm.names(tasks) }
    val limits = async { billing.limits(tasks) }
    ctx.register(Customers(names.await(), limits.await()))
}
```

You can also register a pipeline directly on `Varde.Builder` with `pipeline(topic) { ... }` or on
`Varde` before `start()` with `varde.registerPipeline(topic) { ... }`.

## Testing (`varde-junit`)

When `varde-junit` is on the classpath, `varde-kotlin` provides lightweight helpers for embedded
Postgres and DB-free tests:

```kotlin
import io.github.khopland.varde.kotlin.claimOnly
import io.github.khopland.varde.kotlin.runSuspend
import io.github.khopland.varde.kotlin.testTask
import io.github.khopland.varde.kotlin.vardeExtension
import io.github.khopland.varde.kotlin.withContext
import org.junit.jupiter.api.extension.RegisterExtension

class OrdersTest {

    @JvmField
    @RegisterExtension
    val vardeExt = vardeExtension(manualProcessing = true) {
        codecs(JacksonPayloadCodecs(mapper))
        handler(ordersHandler)
    }

    // DB-free unit test
    fun unitTest() {
        val task = testTask(ORDERS, "ord-1", Order("ord-1", 500))
            .withContext(myContext)
        val decision = task.runSuspend { t -> handleOrder(t) }
    }
}
```
