package io.github.khopland.varde;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Task-level telemetry event delivered to {@link VardeObserver#onEvent(TaskEvent)}.
 *
 * <p>One event stream carries enough context (task id, identifier, claim token, failures, lineage,
 * headers, {@code system_meta}, durations and the error) to build metrics, structured logs and
 * tracing spans entirely outside {@code varde-core}.
 *
 * <p>Delivery timing:
 * <ul>
 *   <li>{@link Pushed} fires after the insert statement returns, inside the caller's (or the
 *       parent task's completion) transaction, so the push may still roll back.</li>
 *   <li>{@link Claimed} fires once per claimed batch, before any handler runs.</li>
 *   <li>Each {@link Outcome} fires once per execution attempt, <em>after</em> the decision's
 *       completion transaction resolved: the decided outcome if it committed, or {@link LostClaim}
 *       if it did not.</li>
 * </ul>
 *
 * <p>Events are emitted on engine threads; observers must be fast and must not block. Exceptions
 * thrown by observers are logged and swallowed.
 */
public sealed interface TaskEvent permits TaskEvent.Pushed, TaskEvent.Claimed, TaskEvent.Outcome {

    String topic();

    /**
     * Immutable snapshot of one claimed execution attempt, shared by the {@link Claimed} event and
     * the {@link Outcome} that ends the attempt.
     */
    @JsonPropertyOrder({
        "topic", "taskId", "identifier", "claimToken", "failures", "createdAt", "claimedAt", "parentId", "rootId", "headers",
        "systemMeta"
    })
    final class Run {

        private final String topic;
        private final long taskId;
        private final String identifier;
        private final int claimToken;
        private final int failures;
        private final Instant createdAt;
        private final Instant claimedAt;
        private final @Nullable Long parentId;
        private final @Nullable Long rootId;
        private final Map<String, String> headers;
        private final Map<String, String> systemMeta;

        private Run(Builder b) {
            this.topic = b.topic;
            this.taskId = b.taskId;
            this.identifier = b.identifier;
            this.claimToken = b.claimToken;
            this.failures = b.failures;
            this.createdAt = b.createdAt;
            this.claimedAt = b.claimedAt;
            this.parentId = b.parentId;
            this.rootId = b.rootId;
            this.headers = Map.copyOf(b.headers);
            this.systemMeta = Map.copyOf(b.systemMeta);
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("taskId")
        public long taskId() {
            return taskId;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        /** Monotonic fencing token; increases on every claim, including lease requeues. */
        @JsonProperty("claimToken")
        public int claimToken() {
            return claimToken;
        }

        /** Counted failures before this attempt (0 on the first attempt). */
        @JsonProperty("failures")
        public int failures() {
            return failures;
        }

        /** When the task was pushed (database time). */
        @JsonProperty("createdAt")
        public Instant createdAt() {
            return createdAt;
        }

        /** When this node received the claimed row (database time). */
        @JsonProperty("claimedAt")
        public Instant claimedAt() {
            return claimedAt;
        }

        @JsonProperty("parentId")
        public @Nullable Long parentId() {
            return parentId;
        }

        @JsonProperty("rootId")
        public @Nullable Long rootId() {
            return rootId;
        }

        @JsonProperty("headers")
        public Map<String, String> headers() {
            return headers;
        }

        /** Engine metadata captured at push time (for example W3C {@code traceparent}). */
        @JsonProperty("systemMeta")
        public Map<String, String> systemMeta() {
            return systemMeta;
        }

        /** Time between push and claim; includes any scheduled delay or retry backoff. Never negative. */
        public Duration sincePush() {
            Duration d = Duration.between(createdAt, claimedAt);
            return d.isNegative() ? Duration.ZERO : d;
        }

        public static Builder builder(String topic, long taskId, String identifier, Instant createdAt, Instant claimedAt) {
            return new Builder(topic, taskId, identifier, createdAt, claimedAt);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof Run other
                && topic.equals(other.topic)
                && taskId == other.taskId
                && identifier.equals(other.identifier)
                && claimToken == other.claimToken
                && failures == other.failures
                && createdAt.equals(other.createdAt)
                && claimedAt.equals(other.claimedAt)
                && Objects.equals(parentId, other.parentId)
                && Objects.equals(rootId, other.rootId)
                && headers.equals(other.headers)
                && systemMeta.equals(other.systemMeta);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, taskId, identifier, claimToken, failures, createdAt, claimedAt,
                parentId, rootId, headers, systemMeta);
        }

        @Override
        public String toString() {
            return "Run["
                + "topic=" + topic
                + ", taskId=" + taskId
                + ", identifier=" + identifier
                + ", claimToken=" + claimToken
                + ", failures=" + failures
                + ", createdAt=" + createdAt
                + ", claimedAt=" + claimedAt
                + ", parentId=" + parentId
                + ", rootId=" + rootId
                + ", headers=" + Checks.names(headers)
                + ", systemMeta=" + systemMeta
                + ']';
        }

        /** Builder for {@link Run}. */
        public static final class Builder {

            private final String topic;
            private final long taskId;
            private final String identifier;
            private int claimToken = 1;
            private int failures;
            private final Instant createdAt;
            private final Instant claimedAt;
            private @Nullable Long parentId;
            private @Nullable Long rootId;
            private Map<String, String> headers = Map.of();
            private Map<String, String> systemMeta = Map.of();

            private Builder(String topic, long taskId, String identifier, Instant createdAt, Instant claimedAt) {
                this.topic = Objects.requireNonNull(topic, "topic");
                this.taskId = taskId;
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
                this.claimedAt = Objects.requireNonNull(claimedAt, "claimedAt");
            }

            public Builder claimToken(int claimToken) {
                this.claimToken = claimToken;
                return this;
            }

            public Builder failures(int failures) {
                this.failures = failures;
                return this;
            }

            public Builder parentId(@Nullable Long parentId) {
                this.parentId = parentId;
                return this;
            }

            public Builder rootId(@Nullable Long rootId) {
                this.rootId = rootId;
                return this;
            }

            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            public Builder systemMeta(Map<String, String> systemMeta) {
                this.systemMeta = Objects.requireNonNull(systemMeta, "systemMeta");
                return this;
            }

            public Run build() {
                return new Run(this);
            }
        }
    }

    /** A push has committed: its task was inserted, coalesced into an existing row, or deduplicated. */
    record Pushed(
        String topic,
        long taskId,
        String identifier,
        PushResult.Status status,
        @Nullable Long parentId,
        @Nullable Long rootId
    ) implements TaskEvent {}

    /** One claim statement handed {@code runs} to this node. */
    record Claimed(String topic, List<Run> runs) implements TaskEvent {
        public Claimed {
            runs = List.copyOf(runs);
        }
    }

    /**
     * The end of one execution attempt.
     *
     * <p>{@code handlerDuration} is the handler's wall time (for batch handlers, the whole batch's).
     * {@code commitDuration} is the wall time of the completion transaction that recorded the
     * decision (shared by every task committed in the same batch).
     */
    sealed interface Outcome extends TaskEvent
        permits Completed, Retried, DeadLettered, Later, Waiting, Suspended, Filtered, Cancelled, LostClaim {

        Run run();

        Duration handlerDuration();

        Duration commitDuration();

        /** Name of the pipeline step that produced this outcome, or {@code null} when not attributed to a step. */
        default @Nullable String step() {
            return null;
        }

        @Override
        default String topic() {
            return run().topic();
        }
    }

    /** {@link Decision#success()} or {@link Decision#success(String)} committed. */
    record Completed(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        @Nullable String detail
    ) implements Outcome {}

    /**
     * A retry committed and the task is waiting to run again.
     *
     * @param counted whether this attempt counted against the retry budget
     * @param nextRunAt when the task becomes ready again (database time), if known
     */
    record Retried(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        Throwable error,
        boolean counted,
        @Nullable Instant nextRunAt,
        @Nullable String step
    ) implements Outcome {}

    /**
     * The task became a dead letter.
     *
     * @param exhausted true when a counted retry ran out of attempts (or retry window), false when
     *        the handler (or payload decoding) asked for the dead letter directly
     */
    record DeadLettered(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        Throwable error,
        boolean exhausted,
        @Nullable String step
    ) implements Outcome {}

    /** {@link Decision#later(Duration)} committed. */
    record Later(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        Duration delay,
        @Nullable String step
    ) implements Outcome {}

    /**
     * {@link Decision#waitFor} committed.
     *
     * @param signal the name of the signal
     * @param until when the task gives up on it, or now if it had come already (database time), if known
     */
    record Waiting(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        String signal,
        @Nullable Instant until,
        @Nullable String step
    ) implements Outcome {}

    /** {@link Decision#suspend(String)} committed. */
    record Suspended(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        @Nullable String reason,
        @Nullable String step
    ) implements Outcome {}

    /** {@link Decision#filtered(String)} committed. */
    record Filtered(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        String reason,
        @Nullable String step
    ) implements Outcome {}

    /** The task was cancelled while running and the cancellation committed. */
    record Cancelled(Run run, Duration handlerDuration, Duration commitDuration) implements Outcome {}

    /**
     * The decision for this attempt was not recorded: the claim was fenced (lease lost, task taken
     * by another node) or the completion transaction failed. The task will be delivered again
     * unless another node already finished it; any {@code onCommit} work rolled back.
     *
     * @param intended the decision the handler (or engine) wanted to record
     * @param cause why it was not recorded
     */
    record LostClaim(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        Decision intended,
        Throwable cause
    ) implements Outcome {}
}
