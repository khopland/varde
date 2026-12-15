package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Varde
import io.github.khopland.varde.feed.VardeFeeds
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule
import javax.sql.DataSource

/** The three tiers in one standalone block, mirroring the Spring configurer beans. */
@VardeDsl
class VardeDslRoot {
    internal var taskBlock: (TaskDsl.() -> Unit)? = null
    internal val feedDsl = FeedDslRoot()
    internal val workflowDsl = WorkflowDsl()
    internal var configureBlock: (Varde.Builder.() -> Unit)? = null

    /** Task/topic declarations, as in [vardeTasks]. */
    fun tasks(block: TaskDsl.() -> Unit) {
        taskBlock = block
    }

    /** Feed declarations, as in [vardeFeeds]. */
    fun feeds(block: FeedDslRoot.() -> Unit) {
        feedDsl.apply(block)
    }

    /** Workflow declarations, as in [vardeWorkflows]. */
    fun workflows(block: WorkflowDsl.() -> Unit) {
        workflowDsl.apply(block)
    }

    /**
     * Full access to the underlying builder for everything the DSL does not name: observers, topic
     * extensions, batch contexts, schema, node name, include/exclude, processing flags.
     */
    fun configure(block: Varde.Builder.() -> Unit) {
        configureBlock = block
    }
}

/**
 * Everything [vardeApplication] built: the engine plus the feed and workflow runtimes it registered.
 * Delegates to the engine, so it can be used wherever a [Varde] is expected; keep it when you need
 * the feed or workflow handle (for example `feeds.pollNow("releases")` in a test).
 */
class VardeApplication internal constructor(
    val engine: Varde,
    val feeds: VardeFeeds,
    val flows: VardeFlows,
) : Varde by engine {

    override fun close() {
        engine.close()
        feeds.close()
    }
}

/** A [JsonMapper] with the Kotlin module, for Kotlin data-class payloads. */
fun defaultJsonMapper(): JsonMapper = JsonMapper.builder().addModule(KotlinModule.Builder().build()).build()

/**
 * Builds a [VardeApplication] from one block of tasks, feeds and workflows — no Spring needed:
 *
 * ```
 * val app = vardeApplication(dataSource) {
 *     tasks { topic<Order>("orders") { handle { Decision.success() } } }
 *     feeds { feed("releases", atom(url)) { to(RELEASES, Item::id) } }
 *     workflows { workflow<Order, Receipt>("fulfil") { flow, order -> ... } }
 * }
 * app.start()
 * ```
 *
 * JSON payloads are registered by default (with Kotlin data-class support), so a `data class` works
 * without extra setup. Pass your own [jsonMapper] to share configuration.
 */
fun vardeApplication(
    dataSource: DataSource,
    jsonMapper: JsonMapper = defaultJsonMapper(),
    block: VardeDslRoot.() -> Unit,
): VardeApplication {
    val root = VardeDslRoot().apply(block)

    val flowsBuilder = VardeFlows.builder()
    root.workflowDsl.applyTo(flowsBuilder)
    val flows = flowsBuilder.build()

    val feedsBuilder = VardeFeeds.builder()
    root.feedDsl.applyTo(feedsBuilder)
    val feeds = feedsBuilder.build()

    val builder = Varde.builder(dataSource)
    root.configureBlock?.invoke(builder)
    builder.codecs(JacksonPayloadCodecs(jsonMapper))
    builder.configure(feeds)
    builder.configure(flows)

    val tasks = TaskDsl(flows)
    root.taskBlock?.invoke(tasks)
    tasks.applyTo(builder)
    return VardeApplication(builder.build(), feeds, flows)
}

/**
 * Builds and returns the [Varde] engine — the one-line form of [vardeApplication] when you do not
 * need the feed or workflow handle.
 */
fun varde(
    dataSource: DataSource,
    jsonMapper: JsonMapper = defaultJsonMapper(),
    block: VardeDslRoot.() -> Unit,
): Varde = vardeApplication(dataSource, jsonMapper, block).engine
