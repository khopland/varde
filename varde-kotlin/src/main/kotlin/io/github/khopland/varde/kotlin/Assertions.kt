@file:JvmName("VardeKotlinAssertions")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TopicSpec
import io.github.khopland.varde.junit.DecisionAssert
import io.github.khopland.varde.junit.TaskAssert
import io.github.khopland.varde.junit.TaskSummaryAssert
import io.github.khopland.varde.junit.TestTaskAssert
import io.github.khopland.varde.junit.TopicAssert
import io.github.khopland.varde.junit.VardeAssert
import io.github.khopland.varde.workflow.WorkflowOutcomeAssert
import io.github.khopland.varde.workflow.WorkflowRunAssert
import org.jetbrains.annotations.ApiStatus.Experimental

/** Scopes assertions to topic [S]: `assertThat(ext).topic<Orders>()`. */
@Experimental
@Suppress("UNCHECKED_CAST")
public inline fun <reified S : TopicSpec<*>> VardeAssert.topic(): TopicAssert<*> =
    topic(S::class.java as Class<out TopicSpec<Any>>)

/** Shortcut for `topic<S>().task(identifier)`. */
@Experimental
public inline fun <reified S : TopicSpec<*>> VardeAssert.task(identifier: String): TaskAssert =
    task(S::class.java, identifier)

/** Asserts that exactly [expectedCount] committed pushes targeted topic [S]. */
@Experimental
public inline fun <reified S : TopicSpec<*>> VardeAssert.hasPushed(expectedCount: Int): VardeAssert =
    hasPushed(S::class.java, expectedCount)

/** Asserts that no committed pushes targeted topic [S]. */
@Experimental
public inline fun <reified S : TopicSpec<*>> VardeAssert.hasNothingPushed(): VardeAssert =
    hasNothingPushed(S::class.java)

/** Asserts that this task directly pushed at least one child to topic [S]. */
@Experimental
public inline fun <reified S : TopicSpec<*>> TaskAssert.andPushed(): TaskAssert =
    andPushed(S::class.java)

/** Asserts that this task directly pushed children with [identifiers] to topic [S]. */
@Experimental
public inline fun <reified S : TopicSpec<*>> TaskAssert.andPushed(vararg identifiers: String): TaskAssert =
    andPushed(S::class.java, *identifiers)

/** Asserts that this task's last error references exception type [E]. */
@Experimental
public inline fun <reified E : Throwable> TaskAssert.withError(): TaskAssert =
    withError(E::class.java)

/** Asserts that this task's last error references exception type [E] and contains [messageSubstring]. */
@Experimental
public inline fun <reified E : Throwable> TaskAssert.withError(messageSubstring: String): TaskAssert =
    withError(E::class.java, messageSubstring)

/** Asserts that this task summary's last error references exception type [E]. */
@Experimental
public inline fun <reified E : Throwable> TaskSummaryAssert.withError(): TaskSummaryAssert =
    withError(E::class.java)

/** Asserts that this task summary's last error references exception type [E] and contains [messageSubstring]. */
@Experimental
public inline fun <reified E : Throwable> TaskSummaryAssert.withError(messageSubstring: String): TaskSummaryAssert =
    withError(E::class.java, messageSubstring)

/** Asserts that a push with [identifier] was staged on topic [S]. */
@Experimental
@Suppress("UNCHECKED_CAST")
public inline fun <reified S : TopicSpec<*>, T : Any> TestTaskAssert<T>.stagedPush(identifier: String): TestTaskAssert<T> =
    stagedPush(S::class.java as Class<out TopicSpec<Any>>, identifier)

/** Asserts that no pushes were staged on topic [S]. */
@Experimental
public inline fun <reified S : TopicSpec<*>, T : Any> TestTaskAssert<T>.stagedNoPushes(): TestTaskAssert<T> =
    stagedNoPushes(S::class.java)

/** Asserts that this decision is a retry with cause of type [E]. */
@Experimental
public inline fun <reified E : Throwable> DecisionAssert.isRetryWithCause(): DecisionAssert =
    isRetryWithCause(E::class.java)

/** Asserts that this decision is a dead letter with cause of type [E]. */
@Experimental
public inline fun <reified E : Throwable> DecisionAssert.isDeadLetterWithCause(): DecisionAssert =
    isDeadLetterWithCause(E::class.java)

/** Asserts that this workflow run is waiting for signal type [Sig]. */
@Experimental
public inline fun <reified Sig : Any, O : Any> WorkflowRunAssert<O>.isWaitingFor(): WorkflowRunAssert<O> =
    isWaitingFor(Sig::class.java)

/** Asserts that this workflow run failed with exception type [E]. */
@Experimental
public inline fun <reified E : Throwable, O : Any> WorkflowRunAssert<O>.failedWith(): WorkflowRunAssert<O> =
    failedWith(E::class.java)

/** Asserts that this workflow run failed with exception type [E] and message containing [messageContains]. */
@Experimental
public inline fun <reified E : Throwable, O : Any> WorkflowRunAssert<O>.failedWith(messageContains: String): WorkflowRunAssert<O> =
    failedWith(E::class.java, messageContains)

/** Asserts that this workflow run has published state of type [V] equal to [expected]. */
@Experimental
public inline fun <reified V : Any, O : Any> WorkflowRunAssert<O>.publishedState(expected: V): WorkflowRunAssert<O> =
    publishedState(V::class.java, expected)

/** Asserts that this workflow outcome failed with exception type [E]. */
@Experimental
public inline fun <reified E : Throwable, O : Any> WorkflowOutcomeAssert<O>.failedWith(): WorkflowOutcomeAssert<O> =
    failedWith(E::class.java)

/** Asserts that this workflow outcome failed with exception type [E] and message containing [messageContains]. */
@Experimental
public inline fun <reified E : Throwable, O : Any> WorkflowOutcomeAssert<O>.failedWith(messageContains: String): WorkflowOutcomeAssert<O> =
    failedWith(E::class.java, messageContains)
