package io.github.khopland.varde.kotlin

import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.Retention
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.Topic
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.Varde
import java.time.Instant
import kotlin.time.Duration
import kotlin.time.toJavaDuration

// Varde's own methods with a kotlin.time.Duration, so that `30.seconds` works. Each does what the method of its name does.

/** [TopicOptions.Builder.pollInterval] with a Kotlin [Duration]. */
public fun TopicOptions.Builder.pollInterval(duration: Duration): TopicOptions.Builder = pollInterval(duration.toJavaDuration())

/** [TopicOptions.Builder.listeningPollInterval] with a Kotlin [Duration]. */
public fun TopicOptions.Builder.listeningPollInterval(duration: Duration): TopicOptions.Builder = listeningPollInterval(duration.toJavaDuration())

/** [TopicOptions.Builder.batchDeadline] with a Kotlin [Duration]. */
public fun TopicOptions.Builder.batchDeadline(duration: Duration): TopicOptions.Builder = batchDeadline(duration.toJavaDuration())

/** [TopicOptions.Builder.executionTimeout] with a Kotlin [Duration]. */
public fun TopicOptions.Builder.executionTimeout(duration: Duration): TopicOptions.Builder = executionTimeout(duration.toJavaDuration())

/** [TopicOptions.Builder.batchWait] with a Kotlin [Duration]. */
public fun TopicOptions.Builder.batchWait(duration: Duration): TopicOptions.Builder = batchWait(duration.toJavaDuration())

/** [RetryPolicy.Builder.initialDelay] with a Kotlin [Duration]. */
public fun RetryPolicy.Builder.initialDelay(duration: Duration): RetryPolicy.Builder = initialDelay(duration.toJavaDuration())

/** [RetryPolicy.Builder.maxDelay] with a Kotlin [Duration]. */
public fun RetryPolicy.Builder.maxDelay(duration: Duration): RetryPolicy.Builder = maxDelay(duration.toJavaDuration())

/** [RetryPolicy.Builder.budget] with a Kotlin [Duration]. */
public fun RetryPolicy.Builder.budget(duration: Duration): RetryPolicy.Builder = budget(duration.toJavaDuration())

/** [RetryPolicy.Builder.giveUpAfter] with a Kotlin [Duration]. */
public fun RetryPolicy.Builder.giveUpAfter(duration: Duration): RetryPolicy.Builder = giveUpAfter(duration.toJavaDuration())

/** [Varde.Builder.heartbeatInterval] with a Kotlin [Duration]. */
public fun Varde.Builder.heartbeatInterval(duration: Duration): Varde.Builder = heartbeatInterval(duration.toJavaDuration())

/** [Varde.Builder.nodeLease] with a Kotlin [Duration]. */
public fun Varde.Builder.nodeLease(duration: Duration): Varde.Builder = nodeLease(duration.toJavaDuration())

/** [Varde.Builder.shutdownDrainTimeout] with a Kotlin [Duration]. */
public fun Varde.Builder.shutdownDrainTimeout(duration: Duration): Varde.Builder = shutdownDrainTimeout(duration.toJavaDuration())

/** [Varde.Builder.nodeRetention] with a Kotlin [Duration]. */
public fun Varde.Builder.nodeRetention(duration: Duration): Varde.Builder = nodeRetention(duration.toJavaDuration())

/** [Varde.Builder.batchRetention] with a Kotlin [Duration]. */
public fun Varde.Builder.batchRetention(duration: Duration): Varde.Builder = batchRetention(duration.toJavaDuration())

/** [Varde.Builder.adminHistoryRetention] with a Kotlin [Duration]. */
public fun Varde.Builder.adminHistoryRetention(duration: Duration): Varde.Builder = adminHistoryRetention(duration.toJavaDuration())

/** [Retention.withSucceeded] with a Kotlin [Duration]. */
public fun Retention.withSucceeded(duration: Duration): Retention = withSucceeded(duration.toJavaDuration())

/** [Retention.withFiltered] with a Kotlin [Duration]. */
public fun Retention.withFiltered(duration: Duration): Retention = withFiltered(duration.toJavaDuration())

/** [Retention.withCancelled] with a Kotlin [Duration]. */
public fun Retention.withCancelled(duration: Duration): Retention = withCancelled(duration.toJavaDuration())

/** [Retention.withExpired] with a Kotlin [Duration]. */
public fun Retention.withExpired(duration: Duration): Retention = withExpired(duration.toJavaDuration())

/** [Retention.withDiscarded] with a Kotlin [Duration]. */
public fun Retention.withDiscarded(duration: Duration): Retention = withDiscarded(duration.toJavaDuration())

/** [Retention.withDeadLetters] with a Kotlin [Duration]. */
public fun Retention.withDeadLetters(duration: Duration): Retention = withDeadLetters(duration.toJavaDuration())

/** [TaskDraft.Builder.delay] with a Kotlin [Duration]. */
public fun <T : Any> TaskDraft.Builder<T>.delay(duration: Duration): TaskDraft.Builder<T> = delay(duration.toJavaDuration())

/** [TaskDraft.Builder.ttl] with a Kotlin [Duration]. */
public fun <T : Any> TaskDraft.Builder<T>.ttl(duration: Duration): TaskDraft.Builder<T> = ttl(duration.toJavaDuration())

/** [TaskDraft.Builder.dedupKey] with a Kotlin [Duration] as its window. */
public fun <T : Any> TaskDraft.Builder<T>.dedupKey(key: String, window: Duration): TaskDraft.Builder<T> =
    dedupKey(key, window.toJavaDuration())

/** [TaskDraft.Builder.debounce] with Kotlin [Duration]s. */
public fun <T : Any> TaskDraft.Builder<T>.debounce(quietPeriod: Duration, maxWait: Duration): TaskDraft.Builder<T> =
    debounce(quietPeriod.toJavaDuration(), maxWait.toJavaDuration())

/** [Topic.DraftBuilder.delay] with a Kotlin [Duration]. */
public fun <T : Any, R> Topic.DraftBuilder<T, R>.delay(duration: Duration): Topic.DraftBuilder<T, R> = delay(duration.toJavaDuration())

/** [Topic.DraftBuilder.ttl] with a Kotlin [Duration]. */
public fun <T : Any, R> Topic.DraftBuilder<T, R>.ttl(duration: Duration): Topic.DraftBuilder<T, R> = ttl(duration.toJavaDuration())

/** [Topic.DraftBuilder.dedupKey] with a Kotlin [Duration] as its window. */
public fun <T : Any, R> Topic.DraftBuilder<T, R>.dedupKey(key: String, window: Duration): Topic.DraftBuilder<T, R> =
    dedupKey(key, window.toJavaDuration())

/** [Topic.DraftBuilder.debounce] with Kotlin [Duration]s. */
public fun <T : Any, R> Topic.DraftBuilder<T, R>.debounce(quietPeriod: Duration, maxWait: Duration): Topic.DraftBuilder<T, R> =
    debounce(quietPeriod.toJavaDuration(), maxWait.toJavaDuration())

/** [Task.extendDeadline] with a Kotlin [Duration]. */
public fun Task<*>.extendDeadline(atLeast: Duration): Instant = extendDeadline(atLeast.toJavaDuration())
