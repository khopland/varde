package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task

/**
 * Turns what a handler lambda returned into a [Decision].
 *
 * A handler may return a [Decision] (retry, dead-letter, filter, defer), or nothing at all, which
 * means success. Returning anything else is a mistake — for example a domain object from the last
 * expression of the lambda — and fails loudly instead of being mistaken for success.
 */
internal fun Any?.toDecision(where: String): Decision = when (this) {
    is Decision -> this
    null, Unit -> Decision.SUCCESS
    else -> error(
        "$where returned ${this::class.qualifiedName}; return a Decision, or nothing (Unit) to succeed",
    )
}

/** Batch form of [toDecision]: a `Map<Long, Decision>` is honored, and nothing means every task succeeded. */
internal fun Any?.toBatchDecisions(tasks: List<Task<*>>, where: String): Map<Long, Decision> = when (this) {
    null, Unit -> tasks.associate { it.id() to Decision.SUCCESS }
    is Map<*, *> -> {
        val decisions = LinkedHashMap<Long, Decision>(size)
        for ((key, value) in this) {
            val id = key as? Long ?: error(
                "$where returned a map keyed by ${key?.let { it::class.qualifiedName }}; key decisions by task id (Long)",
            )
            decisions[id] = value.toDecision("$where, decision for task $id")
        }
        decisions
    }
    else -> error(
        "$where returned ${this::class.qualifiedName}; return a Map<Long, Decision>, or nothing (Unit) for all success",
    )
}

/** One decision per task, for the common "everything here worked" case inside `batch { }`. */
fun <T : Any> List<Task<T>>.allSucceeded(): Map<Long, Decision> = associate { it.id() to Decision.SUCCESS }

/** One decision per task, chosen by [decision]. */
fun <T : Any> List<Task<T>>.decidedBy(decision: (Task<T>) -> Decision): Map<Long, Decision> =
    associate { it.id() to decision(it) }

/** One decision per task: [Decision.success] unless [failure] says otherwise. */
fun <T : Any> List<Task<T>>.succeededExcept(failure: (Task<T>) -> Decision?): Map<Long, Decision> =
    associate { it.id() to (failure(it) ?: Decision.SUCCESS) }
