package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.feed.EntryWriter
import io.github.khopland.varde.feed.Feed
import io.github.khopland.varde.feed.FeedOptions
import io.github.khopland.varde.feed.PageWriter
import io.github.khopland.varde.feed.Routing
import io.github.khopland.varde.feed.VardeFeeds
import io.github.khopland.varde.feed.source.AckSource
import io.github.khopland.varde.feed.source.CursorSource
import io.github.khopland.varde.feed.source.FeedSource
import io.github.khopland.varde.feed.source.LiveSource
import java.sql.Connection
import java.util.function.Predicate

/**
 * Configuration of one [Feed], mirroring the fluent Java API.
 *
 * Everything is optional except at least one sink — `to`, `toDraft`, `route`, `onEntry` or `onPage`.
 * `options { }` merges into the current options, so it never resets an earlier assignment.
 */
@VardeDsl
class FeedDsl<E : Any> internal constructor(initial: Feed<E>) {
    internal var current: Feed<E> = initial

    val name: String get() = current.name()
    val source: FeedSource get() = current.source()
    val options: FeedOptions get() = current.options()

    /** Fast in-memory filter, applied before any task creation or DB write. Chained filters are AND-combined. */
    fun filter(predicate: (E) -> Boolean) {
        current = current.filter(Predicate { predicate(it) })
    }

    /** Routes each entry to [topic] with a custom payload. */
    fun <T : Any> to(topic: TopicRef<T>, id: (E) -> String, payload: (E) -> T?) {
        current = current.to(topic, { entry -> id(entry) }, { entry -> payload(entry) })
    }

    /** Routes each entry to [topic] as its own payload. */
    fun to(topic: TopicRef<E>, id: (E) -> String) {
        current = current.to(topic, { entry -> id(entry) })
    }

    /** Routes each entry to a full [TaskDraft], so delay, dedup, priority and headers are available. */
    fun <T : Any> toDraft(topic: TopicRef<T>, mapper: (E) -> TaskDraft<T>?) {
        current = current.toDraft(topic) { entry -> mapper(entry) }
    }

    /** Routes one entry to zero, one or many drafts atomically with the cursor advance. */
    fun route(routing: (E) -> List<TaskDraft<*>>) {
        current = current.route(Routing { entry -> routing(entry) })
    }

    /** Direct JDBC writer per entry, inside the cursor-advance transaction. */
    fun onEntry(writer: (E, Connection) -> Unit) {
        current = current.onEntry(EntryWriter { entry, connection -> writer(entry, connection) })
    }

    /** Direct JDBC batch writer per accepted page, inside the cursor-advance transaction. */
    fun onPage(writer: (List<E>, Connection) -> Unit) {
        current = current.onPage(PageWriter { entries, connection -> writer(entries, connection) })
    }

    /** Replaces the whole option set. */
    fun options(options: FeedOptions) {
        current = current.options(options)
    }

    /**
     * Updates the option set with named properties, keeping everything not assigned in [block].
     *
     * ```
     * options {
     *     pageSize = 50
     *     pollInterval = 5.seconds
     * }
     * ```
     */
    fun options(block: FeedOptionsBuilder.() -> Unit) {
        current = current.options(current.options().copy(block))
    }
}

/** Feed declarations, applied to a [VardeFeeds.Builder]. */
@VardeDsl
class FeedDslRoot {
    internal val feeds = mutableListOf<Feed<*>>()
    private val names = mutableSetOf<String>()

    fun <E : Any> feed(name: String, source: CursorSource<E, *>, block: FeedDsl<E>.() -> Unit): Feed<E> {
        return define(name, Feed.of(name, source), block)
    }

    fun <E : Any> feed(name: String, source: AckSource<E, *>, block: FeedDsl<E>.() -> Unit): Feed<E> {
        return define(name, Feed.of(name, source), block)
    }

    fun <E : Any> feed(name: String, source: LiveSource<E>, block: FeedDsl<E>.() -> Unit): Feed<E> {
        return define(name, Feed.of(name, source), block)
    }

    private fun <E : Any> define(name: String, feed: Feed<E>, block: FeedDsl<E>.() -> Unit): Feed<E> {
        if (!names.add(name)) {
            throw IllegalArgumentException("Duplicate feed registration: '$name'")
        }
        val configured = FeedDsl(feed).apply(block).current
        require(configured.hasSink()) {
            "Feed '$name' declares no sink; add to(...), toDraft(...), route(...), onEntry(...) or onPage(...)"
        }
        feeds += configured
        return configured
    }
}

/** Applies every declared feed to [builder]. */
fun FeedDslRoot.applyTo(builder: VardeFeeds.Builder) {
    feeds.forEach(builder::feed)
}
