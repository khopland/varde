package io.github.khopland.varde;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * What an operator can do to some tasks: those with given ids ({@link VardeAdmin#tasks(long...)},
 * {@link TopicAdmin#tasks(long...)}), or those that a {@link VardeAdmin.Selector} picks
 * ({@link VardeAdmin#tasks(VardeAdmin.Selector)}).
 *
 * <p>Every method returns how many tasks it changed, and leaves out the ones that it doesn't apply to: {@link #cancel()}
 * on a dead letter does nothing, for example. With a selector, one call changes at most {@link VardeAdmin.Selector#limit()}
 * tasks, the lowest ids first, in one statement. It skips tasks that something else has locked just then, and does not
 * match the ones that it has changed again. So call it until it returns 0 to change them all.
 */
public interface TaskAdmin {

    /**
     * Pushes dead letters again: each becomes a new task with all its attempts left, and wakes the topic's workers on
     * every node. Accepts identifier, headers, created, dead and error filters.
     */
    int revive();

    /**
     * Pushes dead letters again with optional rate-limiting / pacing. When {@link VardeAdmin.ReviveOptions#ratePerSecond()}
     * is set, revived copies are staggered into the future so downstream services are not flooded.
     */
    default VardeAdmin.ReviveResult revive(VardeAdmin.ReviveOptions options) {
        throw new UnsupportedOperationException("revive(ReviveOptions) is not supported by this TaskAdmin implementation");
    }

    /** {@link #discard(String, String)} without saying why. */
    default int discard() {
        return discard(null, null);
    }

    /**
     * Gives up on dead letters: they finish with outcome {@link VardeAdmin.Outcome#DISCARDED} and keep their payload and last
     * error, so they can be {@linkplain VardeAdmin#replay(long) replayed} for as long as the topic keeps them. Accepts the
     * same filters as {@link #revive()}.
     *
     * @param reason      why, for whoever looks at the task later
     * @param discardedBy who did it
     */
    int discard(@Nullable String reason, @Nullable String discardedBy);

    /** Runs delayed tasks and those that wait for a retry now. Accepts identifier, headers, created and state filters. */
    int runNow();

    /**
     * Cancels tasks. Ready and scheduled ones finish with outcome {@link VardeAdmin.Outcome#CANCELLED}. A running one gets a
     * request (see {@link Task#isCancelRequested()}) and finishes when its handler returns. Accepts identifier, headers,
     * created and state filters.
     */
    int cancel();

    /**
     * Moves ready and scheduled tasks to {@code runAt}; a time that has passed is {@link #runNow()}. Running tasks are left
     * alone, and claims and failures are kept. Accepts identifier, headers, created and state filters. When you call it until
     * it returns 0, pass the same {@code runAt} every time.
     *
     * <p>On an {@link Ordering#SINGULAR} topic, a task that has run before keeps its key's place in line while it waits, as
     * it does before a retry. One that has never run lets later tasks of its key go first, like a delayed push.
     */
    int reschedule(Instant runAt);

    /**
     * Changes the priority of ready and scheduled tasks, in the range of {@link TaskDraft.Builder#priority(int)}. Tasks on
     * {@link Ordering#SINGULAR} topics are left alone: their order is priority and then id, so a later task of a key
     * could overtake an earlier one. Accepts identifier, headers, created and state filters.
     *
     * @throws IllegalArgumentException if a selector picks tasks of a {@link Ordering#SINGULAR} topic
     */
    int reprioritize(int priority);

    /** {@link #suspend(String)} without a reason. */
    default int suspend() {
        return suspend(null);
    }

    /** Puts ready and scheduled tasks aside until {@link #resume()}. Accepts identifier, headers, created and state filters. */
    int suspend(@Nullable String reason);

    /**
     * Makes suspended tasks ready again and wakes the topic's workers on every node. Accepts identifier, headers and created
     * filters, and an error filter that looks at the reason.
     */
    int resume();
}
