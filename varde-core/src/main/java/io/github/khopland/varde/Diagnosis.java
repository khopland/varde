package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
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
     */
    public static final class Finding {

        private final Problem problem;
        private final String message;
        private final String advice;
        private final @Nullable String topic;
        private final @Nullable Long taskId;
        private final @Nullable Instant since;
        private final @Nullable Diagnostic diagnostic;

        Finding(
            Problem problem,
            String message,
            String advice,
            @Nullable String topic,
            @Nullable Long taskId,
            @Nullable Instant since,
            @Nullable Diagnostic diagnostic
        ) {
            this.problem = Objects.requireNonNull(problem, "problem");
            this.message = Objects.requireNonNull(message, "message");
            this.advice = Objects.requireNonNull(advice, "advice");
            this.topic = topic;
            this.taskId = taskId;
            this.since = since;
            this.diagnostic = diagnostic;
        }

        @JsonProperty("problem")
        public Problem problem() {
            return problem;
        }

        /** What is wrong, for people. */
        @JsonProperty("message")
        public String message() {
            return message;
        }

        /** What to do about it, for people. */
        @JsonProperty("advice")
        public String advice() {
            return advice;
        }

        /** The topic that it is about, if it is about one. */
        @JsonProperty("topic")
        public @Nullable String topic() {
            return topic;
        }

        /** A task to look at, if there is one. */
        @JsonProperty("taskId")
        public @Nullable Long taskId() {
            return taskId;
        }

        /** Since when, if that is known. */
        @JsonProperty("since")
        public @Nullable Instant since() {
            return since;
        }

        /** Structured diagnostic with error code, comparisons, and copy-pasteable fixes, if available. */
        @JsonProperty("diagnostic")
        public @Nullable Diagnostic diagnostic() {
            return diagnostic;
        }

        public static Builder builder(Problem problem, String message, String advice) {
            return new Builder(problem, message, advice);
        }

        public Builder toBuilder() {
            return new Builder(problem, message, advice)
                .topic(topic)
                .taskId(taskId)
                .since(since)
                .diagnostic(diagnostic);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof Finding other
                && problem == other.problem
                && message.equals(other.message)
                && advice.equals(other.advice)
                && Objects.equals(topic, other.topic)
                && Objects.equals(taskId, other.taskId)
                && Objects.equals(since, other.since)
                && Objects.equals(diagnostic, other.diagnostic);
        }

        @Override
        public int hashCode() {
            return Objects.hash(problem, message, advice, topic, taskId, since, diagnostic);
        }

        @Override
        public String toString() {
            return "Finding["
                + "problem=" + problem
                + ", message=" + message
                + ", advice=" + advice
                + ", topic=" + topic
                + ", taskId=" + taskId
                + ", since=" + since
                + ", diagnostic=" + diagnostic
                + ']';
        }

        /** Builder for {@link Finding}. */
        public static final class Builder {
            private final Problem problem;
            private final String message;
            private final String advice;
            private @Nullable String topic;
            private @Nullable Long taskId;
            private @Nullable Instant since;
            private @Nullable Diagnostic diagnostic;

            private Builder(Problem problem, String message, String advice) {
                this.problem = Objects.requireNonNull(problem, "problem");
                this.message = Objects.requireNonNull(message, "message");
                this.advice = Objects.requireNonNull(advice, "advice");
            }

            public Builder topic(@Nullable String topic) {
                this.topic = topic;
                return this;
            }

            public Builder taskId(@Nullable Long taskId) {
                this.taskId = taskId;
                return this;
            }

            public Builder since(@Nullable Instant since) {
                this.since = since;
                return this;
            }

            public Builder diagnostic(@Nullable Diagnostic diagnostic) {
                this.diagnostic = diagnostic;
                return this;
            }

            public Finding build() {
                return new Finding(problem, message, advice, topic, taskId, since, diagnostic);
            }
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
        /** Tasks wait for a claim gate, such as a rate limit. */
        GATE,
        /** Many tasks of a topic have failed and wait for another attempt. */
        FAILING,
        /** Tasks wait although nothing blocks them: more come than are handled. */
        BACKLOG,
        /** All topics together have more tasks than {@link Varde.Builder#maxTotalQueueSize}. */
        HEALTH_LIMIT,
        /** The options of a topic on this node are not the ones that are stored, which other nodes may use. */
        SETTINGS_DIFFER,
        /** This node does not hear when other nodes push, and finds their tasks only by polling. */
        NO_NOTIFICATIONS,
        /** Something could not be checked, so it may be wrong without being listed here. */
        NOT_CHECKED
    }
}
