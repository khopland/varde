package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Why a task is where it is: {@link VardeAdmin#explain(long)}.
 *
 * @param taskId  the task
 * @param topic   its topic
 * @param reasons never empty; what holds the task back the most comes first
 */
public record TaskExplanation(long taskId, String topic, List<Reason> reasons) {

    public TaskExplanation {
        reasons = List.copyOf(reasons);
    }

    /**
     * One reason.
     *
     * @param message the same in words, for people
     * @param taskId  the other task that this is about, if there is one
     * @param at      when it ends, or when it happened if it is over
     */
    public record Reason(Cause cause, String message, @Nullable Long taskId, @Nullable Instant at) {}

    /** What can keep a task from running. More may be added in any release. */
    public enum Cause {
        /** It is not queued any more: it finished, or is a dead letter. */
        FINISHED,
        /** A node runs it now. */
        RUNNING,
        /** The node that had it is gone. Another node takes it over within seconds. */
        NODE_LOST,
        /** An operator or its handler has put it aside. */
        SUSPENDED,
        /** The topic is paused. */
        TOPIC_PAUSED,
        /** No node that runs tasks is running, or none can reach the database. Producer-only nodes don't count. */
        NO_NODE,
        /**
         * Nodes are running, but none of them runs the topic: none has its handler, or their {@code includeTopics} and
         * {@code excludeTopics} leave it out.
         */
        NO_HANDLER,
        /** It is not due yet, waits for a retry, or waits for a signal ({@link Decision#waitFor}). */
        SCHEDULED,
        /** On a {@link Ordering#SINGULAR} topic, another task of its key runs. */
        KEY_RUNNING,
        /** On a {@link Ordering#SINGULAR} topic, an earlier task of its key waits for a retry or a signal. */
        KEY_RETRYING,
        /** A suspended task blocks its key ({@link LaneBlocking#ON_DEAD_LETTER_AND_SUSPENDED}). */
        KEY_SUSPENDED,
        /** A dead letter blocks its key ({@link LaneBlocking}). */
        KEY_DEAD_LETTER,
        /** On a {@link Ordering#FAIR} topic, its key runs as many tasks as {@code maxConcurrencyPerKey} allows. */
        KEY_LIMIT,
        /** Other tasks of its key are ahead of it. */
        KEY_QUEUE,
        /** Other tasks of its topic are ahead of it. */
        QUEUE,
        /**
         * Only other nodes run the topic: the node that was asked is producer-only, has no handler for it, or leaves it out by
         * {@code includeTopics} and {@code excludeTopics}. One of the others has to be asked if a gate or its concurrency holds
         * it back.
         */
        NOT_HANDLED_HERE,
        /** A claim gate, such as a rate limit, holds back the topic on the node that was asked. */
        GATE,
        /** The node that was asked runs as many tasks of the topic as its {@code concurrency} allows. */
        NODE_BUSY,
        /** Nothing holds it back, so a node is about to take it. */
        NOTHING
    }
}
