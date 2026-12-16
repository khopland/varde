package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Ordering
import io.github.khopland.varde.Retention
import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.TopicHealthThresholds
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.feed.FeedOptions
import io.github.khopland.varde.feed.PoisonPolicy
import io.github.khopland.varde.flow.KeyUniqueness
import io.github.khopland.varde.flow.StartOptions
import io.github.khopland.varde.flow.WorkflowOptions
import java.time.Duration
import java.time.Instant

/**
 * Property-style builder for [TopicOptions]. Every field is writable, and anything left alone keeps its
 * default — unlike the old positional helper, which silently dropped the fields it did not name.
 *
 * ```
 * topic<Order>("orders", topicOptions {
 *     ordering = Ordering.SINGULAR
 *     concurrency = 4
 *     pollInterval = 25.milliseconds
 *     retention = Retention.allOutcomes(30.days)
 * })
 * ```
 */
class TopicOptionsBuilder internal constructor(defaults: TopicOptions = TopicOptions.defaults()) {
    var ordering: Ordering = defaults.ordering()
    var blockLaneOnDeadLetter: Boolean = defaults.blockLaneOnDeadLetter()
    var retryPolicy: RetryPolicy = defaults.retryPolicy()
    var concurrency: Int = defaults.concurrency()
    var batchSize: Int = defaults.batchSize()
    var pollInterval: Duration = defaults.pollInterval()
    var retention: Retention = defaults.retention()
    var settingsVersion: Int = defaults.settingsVersion()
    var batchDeadline: Duration = defaults.batchDeadline()
    var listeningPollInterval: Duration = defaults.listeningPollInterval()
    var healthThresholds: TopicHealthThresholds = defaults.healthThresholds()

    internal fun build(): TopicOptions = TopicOptions(
        ordering,
        blockLaneOnDeadLetter,
        retryPolicy,
        concurrency,
        batchSize,
        pollInterval,
        retention,
        settingsVersion,
        batchDeadline,
        listeningPollInterval,
        healthThresholds,
    )
}

/** Builds [TopicOptions] with named properties; see [TopicOptionsBuilder]. */
fun topicOptions(block: TopicOptionsBuilder.() -> Unit): TopicOptions =
    TopicOptionsBuilder().apply(block).build()

/** A copy of these options with [block] applied on top. */
fun TopicOptions.copy(block: TopicOptionsBuilder.() -> Unit): TopicOptions =
    TopicOptionsBuilder(this).apply(block).build()

/** Property-style builder for [FeedOptions]. */
class FeedOptionsBuilder internal constructor(defaults: FeedOptions = FeedOptions.defaults()) {
    var pageSize: Int = defaults.pageSize()
    var pollInterval: Duration = defaults.pollInterval()
    var concurrency: Int = defaults.concurrency()
    var poisonPolicy: PoisonPolicy = defaults.poisonPolicy()

    internal fun build(): FeedOptions = FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy)
}

/** Builds [FeedOptions] with named properties; see [FeedOptionsBuilder]. */
fun feedOptions(block: FeedOptionsBuilder.() -> Unit): FeedOptions =
    FeedOptionsBuilder().apply(block).build()

/** A copy of these options with [block] applied on top, keeping everything not assigned. */
fun FeedOptions.copy(block: FeedOptionsBuilder.() -> Unit): FeedOptions =
    FeedOptionsBuilder(this).apply(block).build()

/** Property-style builder for [WorkflowOptions]. */
class WorkflowOptionsBuilder internal constructor(defaults: WorkflowOptions = WorkflowOptions.defaults()) {
    var concurrency: Int = defaults.concurrency()
    var keyUniqueness: KeyUniqueness = defaults.keyUniqueness()
    var retention: Duration = defaults.retention()
    var version: Int = defaults.version()
    var activationDeadline: Duration = defaults.activationDeadline()
    var retryPolicy: RetryPolicy = defaults.retryPolicy()

    internal fun build(): WorkflowOptions = WorkflowOptions(
        concurrency,
        keyUniqueness,
        retention,
        version,
        activationDeadline,
        retryPolicy,
    )
}

/** Builds [WorkflowOptions] with named properties; see [WorkflowOptionsBuilder]. */
fun workflowOptions(block: WorkflowOptionsBuilder.() -> Unit): WorkflowOptions =
    WorkflowOptionsBuilder().apply(block).build()

/** A copy of these options with [block] applied on top. */
fun WorkflowOptions.copy(block: WorkflowOptionsBuilder.() -> Unit): WorkflowOptions =
    WorkflowOptionsBuilder(this).apply(block).build()

/**
 * Property-style builder for [StartOptions].
 *
 * [delay] and [runAt] are mutually exclusive in the engine, so assigning one clears the other: the
 * last assignment wins. That keeps `startOptions { }.copy { runAt = ... }` usable.
 */
class StartOptionsBuilder internal constructor(defaults: StartOptions = StartOptions.defaults()) {
    var keyUniqueness: KeyUniqueness? = defaults.keyUniqueness()

    var delay: Duration? = defaults.delay()
        set(value) {
            field = value
            if (value != null) runAt = null
        }

    var runAt: Instant? = defaults.runAt()
        set(value) {
            field = value
            if (value != null) delay = null
        }

    internal fun build(): StartOptions = StartOptions(keyUniqueness, delay, runAt)
}

/** Builds [StartOptions] with named properties; see [StartOptionsBuilder]. */
fun startOptions(block: StartOptionsBuilder.() -> Unit): StartOptions =
    StartOptionsBuilder().apply(block).build()

/** A copy of these options with [block] applied on top. */
fun StartOptions.copy(block: StartOptionsBuilder.() -> Unit): StartOptions =
    StartOptionsBuilder(this).apply(block).build()
