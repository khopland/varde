# Kotlin (`varde-kotlin`)

> **Experimental.** The API of this module may change in any release; see
> [experimental modules](../README.md#experimental-modules).

`varde-kotlin` makes Varde read like Kotlin. It adds nothing to `varde-core`: it is extension functions and builders over
the Java API, so everything else in these guides holds. Add it next to `varde-core` or the starter:

```xml
<dependency>
  <groupId>io.github.khopland.varde</groupId>
  <artifactId>varde-kotlin</artifactId>
</dependency>
```

## Pushing

```kotlin
interface Orders : TopicSpec<Order>

varde.push<Orders>("order-42", order)      // the topic as a type argument
varde.push(Orders::class, "order-42", order) // the same, and the compiler checks the payload's type
varde.push<Recalculate>("customer-7")        // a topic without payload
varde.replace<Orders>("order-42", changed)
varde.coalesce<Orders>("order-42", order)
```

Kotlin can't tell the type of the payload from a type argument alone, so `push<Orders>` checks it when it runs and throws
`IllegalArgumentException` for a payload of another type. Inside a handler, `task.push<Shipments>(id, payload)` and
`task.sameKey<Shipments>(payload)` push when the task commits.

## Handlers

```kotlin
val orders = topicHandler(Orders::class, { concurrency(8) }) { task ->
    fulfil(task.payload()!!)
    Decision.success()
}
```

A handler whose code suspends:

```kotlin
val orders = suspendHandler(Orders::class) { task ->
    val customer = async { customers.find(task.payload()!!.customerId) }
    shipping.ship(task.payload()!!, customer.await())
    Decision.success()
}

class ShipOrderHandler(private val shipping: ShippingClient) : SuspendTopicHandler<Order>() {
    override suspend fun handleSuspending(task: Task<Order>): Decision {
        shipping.ship(task.payload()!!)
        return Decision.success()
    }
}
```

Varde runs each task on a virtual thread of its own. A suspend handler runs in `runBlocking` on that thread, so a
suspension parks only the virtual thread, coroutines that the handler starts end before the task does, and the task ends
as the handler returns or throws. `withContext(Dispatchers.IO)` and others work as anywhere. The optional `context`
argument, or `coroutineContext` in a `SuspendTopicHandler`, adds elements such as a `CoroutineName`. Register them as
beans or with `Varde.Builder.handler(...)`, as any [handler](tasks.md#handlers).

[Steps that run once](tasks.md#steps-that-run-once) take their type from the type argument, and `suspendOnce` is for code that
suspends:

```kotlin
val charge = task.onceOf<Charge>("charge") { payments.charge(order) }
val label = task.suspendOnce<String>("label") { shipping.label(order, charge) }
```

## Pipelines

```kotlin
val invoices = pipeline(Invoices::class) {
    configure { batchSize(100) }
    skipIf("paid") { task, _ -> ledger.isPaid(task.identifier()) }
    step("charge") { task, _ -> payments.charge(task.payload()!!); Decision.success() }
    suspendStep("notify", concurrency = 8) { task, _ -> mail.send(task.payload()!!); Decision.success() }
    each("receipt") { task, _ -> task.push<Receipts>(task.identifier(), receiptOf(task)) }
}
```

`suspendStep` with a `concurrency` above 1 runs that many tasks of a batch at the same time, each on a virtual thread of
its own. `java { ... }` gives the Java `Pipeline.TopicBuilder` for what the builder lacks, such as `prefetch` and batch
steps. See [pipelines](pipelines.md).

## Workflows

With `varde-workflow` on the class path:

```kotlin
interface Greeting : WorkflowSpec<String, String>

val greeting = workflow(Greeting::class) {
    configure { batchSize(50) }
    step<Charge>("charge") { run, _ -> payments.charge(run.input()!!, run.idempotencyKey()) }
    retry(RetryPolicy.standard().attempts(5))
    sleep("cooldown", Duration.ofHours(1))
    suspendStep<Receipt>("receipt") { run, ctx -> receipts.issue(ctx.require(run, Charge::class.java)) }
    returns { run, ctx -> ctx.require(run, Receipt::class.java).text }
}
```

`retry` and `timeout` apply to the step before them, as in Java. `returns` comes last, and a workflow without it
returns nothing.
`java { ... }` gives the Java `Workflow.Builder`. See [workflows](workflows.md).

A [plain method](workflows.md#workflows-as-plain-methods) uses `Flow` as in Java. `stepOf` and `transactOf` take the type of the
result from the type argument, so a list or a map needs no `TypeRef`:

```kotlin
val lines = flow.stepOf<List<Line>>("lines") { orders.lines(order.id) }
val labels = flow.mapParallel("line", lines, 4) { branch, line -> branch.stepOf<Label>("label") { printer.label(line) } }
```

## Testing

`VardeExtension` and `VardeTester` work as in Java. A JUnit extension in Kotlin is a `@JvmField`:

```kotlin
@JvmField
@RegisterExtension
val ext: VardeExtension = VardeExtension.create().configure { it.handler(orders) }
```

With `varde-junit` and `assertj-core` on the test classpath, `varde-kotlin` adds reified extensions on
`VardeAssertions` and `WorkflowAssertions` (`topic<Orders>()`, `task<Orders>(...)`, `andPushed<Shipments>(...)`,
`withError<IllegalStateException>()`, `isWaitingFor<Approval>()`):

```kotlin
VardeAssertions.assertThat(ext)
    .topic<Invoices>()
        .wasPushed(2)
        .task("i-1").succeeded().andPushed<Receipts>("i-1").andTopic()
        .task("i-2").filtered()
    .and()
    .hasNoDeadLetters()
```

See [testing](testing.md).
