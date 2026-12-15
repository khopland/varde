# Varde Kotlin

Kotlin extensions and DSLs for Varde's three tiers — tasks, feeds and workflows — with no new runtime.
Everything compiles down to the Java API you already know, so a Kotlin application can use
`TopicRef<Order>` instead of `new TypeRef<Order>() {}` and `vardeTasks { }` instead of a
`VardeConfigurer` lambda.

```kotlin
dependencies {
    implementation("io.github.khopland.varde:varde-kotlin")
    // For the Spring entry points (vardeTasks / vardeFeeds / vardeWorkflows):
    implementation("io.github.khopland.varde:varde-spring-boot-starter")
}
```

## Standalone

```kotlin
val app = vardeApplication(dataSource) {
    tasks {
        topic<Order>("orders") {
            handle { task ->
                charge(task.requirePayload())
                Decision.success()
            }
        }
    }
    feeds {
        feed("releases", atom(url)) { to(RELEASES, Release::id) }
    }
    workflows {
        workflow<Order, Receipt>("fulfil") { flow, order ->
            flow.step("charge") { payments.charge(order.id) }
        }
    }
}
app.start()
```

JSON payloads — Kotlin data classes included — are registered by default with a
`JsonMapper` that has `KotlinModule`. Pass your own mapper as the second argument to share
configuration: `vardeApplication(dataSource, jsonMapper) { }`. `varde(dataSource) { }` is the
one-line form that returns just the `Varde` engine.

`configure { }` gives the raw `Varde.Builder` for observers, topic extensions, batch contexts,
schema, node name, include/exclude, and processing flags.

## Spring

The three entry points return beans that the starter's auto-configuration collects:

```kotlin
@Configuration(proxyBeanMethods = false)
class VardeConfig {

    @Bean
    fun orderTopics() = vardeTasks {
        topic<Order>("orders") {
            handle { task -> Decision.success() }
        }
    }

    @Bean
    fun releaseFeeds() = vardeFeeds {
        feed("releases", atom(url)) { to(RELEASES, Release::id) }
    }

    @Bean
    fun fulfilment() = vardeWorkflows {
        workflow<Order, Receipt>("fulfil") { flow, order ->
            flow.step("charge") { payments.charge(order.id) }
        }
    }

    @Bean
    fun schedules() = vardeRecurring {
        fixedRate("nightly-digest", DIGEST, "daily", 1.days)
        cron("weekly-report", REPORT, "weekly", "0 6 * * 1")
    }
}
```

`varde-kotlin` also registers a `KotlinModule` bean, so Spring Boot's `JsonMapper` — and therefore
Varde's Jackson codec — understands data classes without further setup. When there is no Jackson
auto-configuration at all, it contributes a Kotlin-aware `JsonMapper`.

A handler that needs the engine (a task that pushes a follow-up) cannot take `Varde` in its
constructor without a cycle. Inject `ObjectProvider<Varde>` and resolve it on use, or push through
the `Pusher` available in the handler's `Task`.

## Typed references

```kotlin
val ORDERS: TopicRef<Order> = topicRef("orders")     // same as topic("orders")
val FULFIL = workflowRef<Order, Receipt>("fulfil")
val CANCELLED = signalRef<OrderId>("cancelled")
val BATCH: TypeRef<List<OrderId>> = typeRef()        // generics preserved
```

`typeRef<Unit>()` maps to `Void`, so a payload-free topic uses the built-in void codec.

## Pushing

```kotlin
varde.push(ORDERS, order.id, order)

varde.push(ORDERS, order.id, order) {
    dedupKey("order-${order.id}")
    delay(30.seconds)
    priority(5)
    header("trace-id", traceId)
}
```

`Task.payload` is a nullable property, and `task.requirePayload()` throws a message naming the task
when a payload was expected but absent.

## Options and durations

Every option type has a property-style builder that starts from the documented defaults:

```kotlin
topic<Order>(
    "orders",
    topicOptions {
        ordering = Ordering.SINGULAR
        concurrency = 4
        pollInterval = 250.milliseconds
        retryPolicy = RetryPolicy.exponential(1.seconds, 1.minutes)
        retention = Retention.allOutcomes(30.days)
    },
) {
    handle { Decision.success() }
}
```

`feedOptions { }`, `workflowOptions { }` and `startOptions { }` work the same way, and
`1.milliseconds` … `7.days` are available on `Int` and `Long`.

## Tasks

```kotlin
topic<Order>("orders") {
    handle { task -> Decision.success() }                 // one task

    batch { tasks -> tasks.associate { it.id() to Decision.success() } }

    checkpointed { task, checkpoints ->                   // needs a VardeFlows
        checkpoints.use(payments).charge(task.requirePayload().id)
        Decision.success()
    }

    pipeline {                                            // multi-step, journaled per batch
        step("validate") { task, _ -> Decision.success() }
        parallel {
            branch { step("charge") { _, _ -> Decision.success() } }
            branch { step("reserve") { _, _ -> Decision.success() } }
        }
        batch("settle") { tasks, _ -> tasks.associate { it.id() to Decision.success() } }
    }
}

producerTopic<String>("outbox")                           // no local workers
```

Exactly one of `handle`, `batch`, `checkpointed` and `pipeline` is allowed; a second one fails the
declaration immediately instead of being silently ignored.

## Feeds

```kotlin
feed("releases", atom(url)) {
    filter { it.title.isNotBlank() }
    to(RELEASES, Release::id)                             // entry is the payload
    to(RELEASES, Release::id) { it.title }                // or map a payload
    toDraft(RELEASES) { release ->                        // full TaskDraft control
        TaskDraft.builder(RELEASES, release.id).payload(release).dedupKey(release.id).build()
    }
    route { entry -> listOf(draftA, draftB) }             // fan out atomically
    onEntry { entry, connection -> /* same transaction */ }
    onPage { entries, connection -> /* same transaction */ }
    options {
        pageSize = 50
        pollInterval = 5.seconds
        concurrency = 2
        poisonPolicy = PoisonPolicy.HALT
    }
}
```

## Workflows

```kotlin
workflow<Order, Receipt>("fulfil") { flow, order -> ... }        // generic body
workflow<Order>("cleanup") { flow, order -> ... }                // no result (output is Void)
workflow(REF) { flow, input -> ... }                             // declared from a WorkflowRef

workflow<Order, Receipt>("fulfil", workflowOptions { concurrency = 3; version = 2 }) { flow, order ->
    flow.step("card") { payments.charge(order.id) }
}
```

`VardeFlow` is a type alias for `io.github.khopland.varde.flow.Flow` when `kotlinx.coroutines.flow.Flow`
is also imported.

## Recurring

`vardeRecurring { }` returns a `RecurringConfigurer` bean that the recurring auto-configuration
registers next to any `RecurringSchedule` beans. For the standalone path:

```kotlin
val app = vardeApplication(dataSource) { /* tasks, feeds, workflows */ }
val scheduler = app.engine.scheduler(dataSource)
scheduler.register(RecurringSchedule.fixedRate("nightly", DIGEST, "daily", null, 1.days))
app.start()
scheduler.start()
```

## Gotchas

- **Parking workflows throw `Error`.** A workflow that sleeps or awaits unwinds with an `Error`, so
  never wrap `flow` calls in `catch (e: Throwable)` or `runCatching`; catch `Exception` when you must.
- **`Flow` collides with coroutines.** Import `io.github.khopland.varde.kotlin.VardeFlow` instead.
- **`@Configuration` classes must set `proxyBeanMethods = false`.** Kotlin classes are final and cannot
  be CGLIB-proxied.
- **`checkpointed { }` needs a `VardeFlows`.** Use `vardeTasks(flows) { }` or the standalone block,
  which builds one for you.
- **Cron is five-field and numeric.** `"0 6 * * 1"` (Monday 06:00), not `"0 0 6 * * MON"`.
- **The Spring entry points need the starter.** `varde-kotlin` compiles against it as `provided`, so a
  non-Spring application keeps the standalone API without pulling Spring in.
