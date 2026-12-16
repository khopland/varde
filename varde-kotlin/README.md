# Varde Kotlin

Kotlin extensions and DSLs for Varde's three tiers — tasks, feeds and workflows — with no new runtime.
Everything compiles down to the Java API you already know, so a Kotlin application can use
`Topic<Order>` instead of `new TypeRef<Order>() {}` and `tasks { }` instead of a `VardeConfigurer`
lambda.

```kotlin
dependencies {
    implementation("io.github.khopland.varde:varde-kotlin")
    // For the Spring entry points (vardeTasks / vardeFeeds / vardeWorkflows / vardeRecurring):
    implementation("io.github.khopland.varde:varde-kotlin-spring")
}
```

`varde-kotlin` has no Spring dependency, so a plain `main` can use the standalone API and nothing else.

## Typed handles

Declare a handle once, then use the same value to register the topic, push to it, route feed entries
into it and schedule it. Producers and workers cannot drift apart, and a typo is a compile error.

```kotlin
val Orders: Topic<Order> = Topic("orders")
val FULFIL = workflowRef<Order, Receipt>("fulfil")
val CANCELLED = signalRef<OrderId>("cancelled")
val BATCH: TypeRef<List<OrderId>> = typeRef()   // generics preserved
```

`Topic<T>` is the engine's `TopicRef<T>` under a shorter name, so it is accepted everywhere a
`TopicRef` is. `Orders.name` and `Orders.payloadType` are properties, and `topic(Orders) { }` returns
the same handle, so a declaration can be written inline:

```kotlin
val Notes = Topic<Unit>("notes")        // Unit maps to the void codec
```

## Standalone

```kotlin
val app = vardeApplication(dataSource) {
    tasks {
        topic(Orders) {
            handle { task -> charge(task.requirePayload()) }   // returning normally is success
        }
    }
    feeds {
        feed("releases", atom(url)) { to(RELEASES, Release::id) }
    }
    workflows {
        workflow(FULFIL) { flow, order ->
            flow.step("charge") { payments.charge(order.id) }
        }
    }
    recurring {
        fixedRate("nightly-digest", DIGEST, "daily", 1.days)
    }
}
app.start()
```

`app` is a `Varde` — it delegates to the engine — plus the `feeds`, `flows` and `scheduler` it built.
`start()` starts the engine and, when the block declared `recurring { }`, starts the scheduler and
registers the schedules; `close()` stops the scheduler, the feeds and the engine, in that order.

`tasks { }`, `feeds { }`, `workflows { }`, `recurring { }` and `configure { }` may each be called more
than once; the blocks accumulate. Declaring the same topic or feed name twice is still an error.

JSON payloads — Kotlin data classes included — are registered by default with a `JsonMapper` that has
`KotlinModule`. Pass your own mapper as the second argument to share configuration, and a
`Supplier<Duration>` as the third to move the engine's and scheduler's clock (tests):

```kotlin
vardeApplication(dataSource, jsonMapper, clockOffset = myTestClock) { }
```

`varde(dataSource) { }` is the one-line form that returns just the `Varde` engine. It rejects a block
that declares `recurring { }`, because a bare engine has no way to start and close the scheduler — use
`vardeApplication` there.

`configure { }` gives the raw `Varde.Builder` for observers, topic extensions, batch contexts,
schema, node name, include/exclude, and processing flags.

## Spring

The entry points return beans that the starter's auto-configuration collects:

```kotlin
@Configuration(proxyBeanMethods = false)
class VardeConfig {

    @Bean
    fun orderTopics() = vardeTasks {
        topic(Orders) {
            handle { task -> charge(task.requirePayload()) }
        }
    }

    @Bean
    fun releaseFeeds() = vardeFeeds {
        feed("releases", atom(url)) { to(RELEASES, Release::id) }
    }

    @Bean
    fun fulfilment() = vardeWorkflows {
        workflow(FULFIL) { flow, order ->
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

`varde-kotlin-spring` also registers a `KotlinModule` bean, so Spring Boot's `JsonMapper` — and
therefore Varde's Jackson codec — understands data classes without further setup. When there is no
Jackson auto-configuration at all, it contributes a Kotlin-aware `JsonMapper`.

A handler that needs the engine (a task that pushes a follow-up) cannot take `Varde` in its
constructor without a cycle. Inject `ObjectProvider<Varde>` and resolve it on use, or push through
the `Pusher` available in the handler's `Task`.

## Handlers

A handler returns a `Decision` when it has something to say, and nothing at all when the task simply
succeeded:

```kotlin
topic(Orders) {
    handle { task -> orders.markPaid(task.requirePayload().id) }             // success
    handle { task -> if (ok) Decision.success() else Decision.retry(cause) } // honored
}
```

A stray value — typically a domain object left as the last expression of the lambda — throws an
`IllegalStateException` naming the topic and the type, instead of being silently treated as success.
The same rule applies to `batch`, `checkpointed` and pipeline `step`/`batch`.

Batch helpers cover the two common shapes without a hand-built map:

```kotlin
batch { tasks -> tasks.allSucceeded() }
batch { tasks -> tasks.decidedBy { decide(it) } }
batch { tasks -> tasks.succeededExcept { task -> if (task.payload.isBad) Decision.deadLetter(cause) else null } }
batch { tasks -> emptyMap() }        // a returned map wins, keyed by task id
```

## Tasks

```kotlin
topic(Orders, topicOptions { ordering = Ordering.SINGULAR; concurrency = 4 }) {
    handle { task -> Decision.success() }                 // one task

    checkpointed { task, checkpoints ->                   // needs a VardeFlows
        checkpoints.use(payments).charge(task.requirePayload().id)
    }

    pipeline {                                            // multi-step, journaled per batch
        step("validate") { task, _ -> Decision.success() }
        parallel {
            branch { step("charge") { _, _ -> Decision.success() } }
            branch { step("reserve") { _, _ -> Decision.success() } }
        }
        batch("settle") { tasks, _ -> tasks.allSucceeded() }
    }
}

producerTopic("outbox")                                   // no local workers
```

Exactly one of `handle`, `batch`, `checkpointed` and `pipeline` is allowed; a second one fails the
declaration immediately instead of being silently ignored.

`task.payload`, `task.id`, `task.identifier` and `task.topic` are properties.
`task.requirePayload()` throws a message naming the task when a payload was expected but absent.

## Pushing

```kotlin
varde.push(Orders, order.id, order)
varde.push(Notes, "note-1")                     // payload-free

varde.push(Orders, order.id, order) {
    dedupKey("order-${order.id}")
    delay(30.seconds)
    priority(5)
    header("trace-id", traceId)
}
```

## Options and durations

Every option type has a property-style builder that starts from the documented defaults, and a `copy`
helper that starts from the current value:

```kotlin
topic(Orders, topicOptions {
    ordering = Ordering.SINGULAR
    concurrency = 4
    pollInterval = 250.milliseconds
    retryPolicy = RetryPolicy.exponential(1.seconds, 1.minutes)
    retention = Retention.allOutcomes(30.days)
}) {
    handle { }
}

topic(Other, TopicOptions.defaults().copy { concurrency = 8 }) { handle { } }
```

`feedOptions { }`, `workflowOptions { }` and `startOptions { }` work the same way, and
`1.milliseconds` … `7.days` are available on `Int` and `Long`. Inside a feed, `options { }` merges into
whatever the feed already has, so it never resets an earlier assignment.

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

`feed(...)` returns the handle it registered. A feed with no sink — none of `to`, `toDraft`, `route`,
`onEntry`, `onPage` — is rejected when it is declared, not when the application starts.

## Workflows

```kotlin
workflow(FULFIL) { flow, order -> ... }                          // declared from a handle
workflow<Order, Receipt>("fulfil") { flow, order -> ... }        // by name
workflow<Order>("cleanup") { flow, order -> ... }                // no result (output is Void)

workflow(FULFIL, workflowOptions { concurrency = 3; version = 2 }) { flow, order ->
    flow.step("card") { payments.charge(order.id) }
}
```

`VardeFlow` is a type alias for `io.github.khopland.varde.flow.Flow` when `kotlinx.coroutines.flow.Flow`
is also imported.

## Recurring

Inside `vardeApplication`, `recurring { }` is started and closed with the application. For a
hand-built engine, ask for a scheduler that shares its schema:

```kotlin
val varde = varde(dataSource) { /* tasks, feeds, workflows */ }
val scheduler = varde.scheduler(dataSource)
scheduler.register(RecurringSchedule.fixedRate("nightly", DIGEST, "daily", null, 1.days))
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
- **The Spring entry points live in `varde-kotlin-spring`.** A non-Spring application depends on
  `varde-kotlin` alone and keeps the standalone API without pulling Spring in.
- **A handler must return a `Decision` or nothing.** Wrap a call whose value you do not want in
  braces, or end the lambda with `Unit`, otherwise the stray value fails the task with a clear error.
