package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * What is wrong with the queue, and what to do about it: {@link VardeAdmin#diagnose()}.
 *
 * @param at       when it was made
 * @param node     the node that made it, which is the one that findings about a node, its settings and its connections are about
 * @param findings empty if all is well; what holds back the most comes first
 */
public record Diagnosis(Instant at, String node, List<Finding> findings) {

    public Diagnosis {
        findings = List.copyOf(findings);
    }

    /**
     * One thing that is wrong, or that could not be checked.
     *
     * @param message    what is wrong, for people
     * @param advice     what to do about it, for people
     * @param topic      the topic that it is about, if it is about one
     * @param taskId     a task to look at, if there is one
     * @param since      since when, if that is known
     * @param diagnostic structured diagnostic with error code, comparisons, and copy-pasteable fixes, if available
     */
    public record Finding(
        Problem problem,
        String message,
        String advice,
        @Nullable String topic,
        @Nullable Long taskId,
        @Nullable Instant since,
        @Nullable Diagnostic diagnostic
    ) {
        public Finding {
            Objects.requireNonNull(problem, "problem");
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(advice, "advice");
        }

        public Finding(
            Problem problem, String message, String advice, @Nullable String topic, @Nullable Long taskId, @Nullable Instant since
        ) {
            this(problem, message, advice, topic, taskId, since, null);
        }
    }

    /** What can be wrong. More may be added in any release. */
    public enum Problem {
        /** This node gets no answer from the database. */
        DATABASE,
        /** This node runs no tasks, though it should: it has stopped, or lost its lease. */
        NODE_DOWN,
        /** Tasks wait, and no node is running. */
        NO_NODE,
        /** Database calls of this node wait for a connection. */
        POOL_TOO_SMALL,
        /** Something keeps Postgres from removing the rows of finished tasks, so that every claim takes longer. */
        CLEANUP_BLOCKED,
        /** Tasks wait on a topic that someone has paused. */
        TOPIC_PAUSED,
        /** Tasks wait on a topic that no running node has a handler for. */
        NO_HANDLER,
        /** A dead letter, a suspended task or one that waits for a retry holds back the other tasks of its key. */
        KEY_BLOCKED,
        /** Tasks wait for a claim gate, such as a rate limit or an open circuit breaker. */
        GATE,
        /** Many tasks of a topic have failed and wait for another attempt. */
        FAILING,
        /** Tasks wait although nothing blocks them: more come than are handled. */
        BACKLOG,
        /** A topic exceeds a limit of its {@link TopicHealthPolicy}, or all of them {@link Varde.Builder#maxTotalQueueSize}. */
        HEALTH_LIMIT,
        /** The options of a topic on this node are not the ones that are stored, which other nodes may use. */
        SETTINGS_DIFFER,
        /** This node does not hear when other nodes push, and finds their tasks only by polling. */
        NO_NOTIFICATIONS,
        /** Something could not be checked, so it may be wrong without being listed here. */
        NOT_CHECKED
    }
}
