package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Varde
import io.github.khopland.varde.feed.VardeFeeds
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import io.github.khopland.varde.recurring.RecurringSchedule
import io.github.khopland.varde.recurring.VardeScheduler
import tools.jackson.databind.JacksonModule
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.Supplier
import javax.sql.DataSource

/** The three tiers in one standalone block, mirroring the Spring configurer beans. */
@VardeDsl
class VardeDslRoot {
    private val taskBlocks = mutableListOf<TaskDsl.() -> Unit>()
    private val configureBlocks = mutableListOf<Varde.Builder.() -> Unit>()
    internal val feedDsl = FeedDslRoot()
    internal val workflowDsl = WorkflowDsl()
    internal val recurringDsl = RecurringDsl()

    /** Task/topic declarations, as in [vardeTasks]. May be called more than once. */
    fun tasks(block: TaskDsl.() -> Unit) {
        taskBlocks += block
    }

    /** Feed declarations, as in [vardeFeeds]. */
    fun feeds(block: FeedDslRoot.() -> Unit) {
        feedDsl.apply(block)
    }

    /** Workflow declarations, as in [vardeWorkflows]. */
    fun workflows(block: WorkflowDsl.() -> Unit) {
        workflowDsl.apply(block)
    }

    /** Recurring schedules, started and stopped together with the application. */
    fun recurring(block: RecurringDsl.() -> Unit) {
        recurringDsl.apply(block)
    }

    /**
     * Full access to the underlying builder for everything the DSL does not name: observers, topic
     * extensions, batch contexts, schema, node name, include/exclude, processing flags. May be
     * called more than once.
     */
    fun configure(block: Varde.Builder.() -> Unit) {
        configureBlocks += block
    }

    internal fun buildTasks(flows: VardeFlows): TaskDsl =
        TaskDsl(flows).also { dsl -> taskBlocks.forEach { dsl.apply(it) } }

    internal fun applyConfigure(builder: Varde.Builder) {
        configureBlocks.forEach { block -> builder.configure { block(it) } }
    }
}

/**
 * Everything [vardeApplication] built: the engine plus the feed, workflow and scheduler runtimes it
 * registered. Delegates to the engine, so it can be used wherever a [Varde] is expected.
 *
 * `start()` starts the engine and, when the block declared `recurring { }`, the scheduler; `close()`
 * stops the scheduler, the feeds and the engine, in that order.
 */
class VardeApplication internal constructor(
    val engine: Varde,
    val feeds: VardeFeeds,
    val flows: VardeFlows,
    /** Non-null only when the block declared `recurring { }`. */
    val scheduler: VardeScheduler?,
    private val schedules: List<RecurringSchedule<*>>,
) : Varde by engine {

    private val started = AtomicBoolean()
    private val closed = AtomicBoolean()

    override fun start() {
        if (!started.compareAndSet(false, true)) {
            engine.start()
            return
        }
        engine.start()
        scheduler?.let { scheduler ->
            scheduler.start()
            registerSchedules(scheduler)
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun registerSchedules(scheduler: VardeScheduler) {
        schedules.forEach { scheduler.register(it as RecurringSchedule<Any>) }
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) {
            return
        }
        scheduler?.close()
        feeds.close()
        flows.close()
        engine.close()
    }
}

/** A [JsonMapper] with the Kotlin module, for Kotlin data-class payloads, plus any [modules] you add. */
fun defaultJsonMapper(vararg modules: JacksonModule): JsonMapper =
    JsonMapper.builder()
        .addModule(KotlinModule.Builder().build())
        .apply { modules.forEach { addModule(it) } }
        .build()

/** Builds a [JsonMapper] from a builder block: `jsonMapper { addModule(JavaTimeModule()) }`. */
fun jsonMapper(block: JsonMapper.Builder.() -> Unit): JsonMapper = JsonMapper.builder().apply(block).build()

/**
 * Builds a [VardeApplication] from one block of tasks, feeds, workflows and recurring schedules — no
 * Spring needed:
 *
 * ```
 * val app = vardeApplication(dataSource) {
 *     tasks {
 *         topic(Orders) { handle { task -> charge(task.requirePayload()) } }
 *     }
 *     feeds { feed("releases", atom(url)) { to(RELEASES, Item::id) } }
 *     workflows { workflow<Order, Receipt>("fulfil") { flow, order -> ... } }
 *     recurring { fixedRate("nightly", Digest, "daily", 1.days) }
 * }
 * app.start()
 * ```
 *
 * JSON payloads are registered by default (with Kotlin data-class support), so a `data class` works
 * without extra setup. Pass your own [jsonMapper] to share configuration, and [clockOffset] to move
 * both the engine's and the scheduler's clock (tests).
 */
fun vardeApplication(
    dataSource: DataSource,
    jsonMapper: JsonMapper = defaultJsonMapper(),
    clockOffset: Supplier<Duration> = Supplier { Duration.ZERO },
    block: VardeDslRoot.() -> Unit,
): VardeApplication {
    val root = VardeDslRoot().apply(block)

    val flowsBuilder = VardeFlows.builder()
    root.workflowDsl.applyTo(flowsBuilder)
    val flows = flowsBuilder.build()

    val feedsBuilder = VardeFeeds.builder()
    root.feedDsl.applyTo(feedsBuilder)
    val feeds = feedsBuilder.build()

    val codecs = JacksonPayloadCodecs(jsonMapper)
    val builder = Varde.builder(dataSource)
    builder.clockOffsetSupplier(clockOffset)
    root.applyConfigure(builder)
    builder.codecs(codecs)
    builder.configure(feeds)
    builder.configure(flows)
    root.buildTasks(flows).applyTo(builder)
    val engine = builder.build()

    val schedules = root.recurringDsl.schedules.toList()
    val scheduler = if (schedules.isEmpty()) {
        null
    } else {
        VardeScheduler(dataSource, engine, codecs, clockOffset, true)
    }
    return VardeApplication(engine, feeds, flows, scheduler, schedules)
}

/**
 * Builds and returns the [Varde] engine — the one-line form of [vardeApplication] when you do not
 * need the feed, workflow or scheduler handle.
 *
 * A block that declares `recurring { }` must use [vardeApplication], because a bare engine has no
 * way to start and close the scheduler.
 */
fun varde(
    dataSource: DataSource,
    jsonMapper: JsonMapper = defaultJsonMapper(),
    clockOffset: Supplier<Duration> = Supplier { Duration.ZERO },
    block: VardeDslRoot.() -> Unit,
): Varde {
    val app = vardeApplication(dataSource, jsonMapper, clockOffset, block)
    check(app.scheduler == null) {
        "This block declares recurring schedules; use vardeApplication(...) so they are started and closed with the app"
    }
    return app.engine
}
