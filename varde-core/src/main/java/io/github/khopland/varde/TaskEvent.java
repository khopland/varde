package io.github.khopland.varde;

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
     *
     * @param claimToken monotonic fencing token; increases on every claim, including lease requeues
     * @param failures counted failures before this attempt (0 on the first attempt)
     * @param createdAt when the task was pushed (database time)
     * @param claimedAt when this node received the claimed row (engine wall clock)
     * @param systemMeta engine metadata captured at push time (for example W3C {@code traceparent})
     */
    record Run(
        String topic,
        long taskId,
        String identifier,
        int claimToken,
        int failures,
        Instant createdAt,
        Instant claimedAt,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Map<String, String> headers,
        Map<String, String> systemMeta
    ) {
        public Run {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(identifier, "identifier");
            Objects.requireNonNull(createdAt, "createdAt");
            Objects.requireNonNull(claimedAt, "claimedAt");
            headers = Map.copyOf(headers);
            systemMeta = Map.copyOf(systemMeta);
        }

        /** Time between push and claim; includes any scheduled delay or retry backoff. Never negative. */
        public Duration sincePush() {
            Duration d = Duration.between(createdAt, claimedAt);
            return d.isNegative() ? Duration.ZERO : d;
        }
    }

    /** A task row was inserted, coalesced into an existing row, or deduplicated. */
    record Pushed(
        String topic,
        long taskId,
        String identifier,
        PushResult.Status status,
        @Nullable Long parentId,
        @Nullable Long rootId
    ) implements TaskEvent {
        public Pushed {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(identifier, "identifier");
            Objects.requireNonNull(status, "status");
        }
    }

    /** One claim statement handed {@code runs} to this node. */
    record Claimed(String topic, List<Run> runs) implements TaskEvent {
        public Claimed {
            Objects.requireNonNull(topic, "topic");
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
        permits Completed, Retried, DeadLettered, Later, Suspended, Filtered, Cancelled, LostClaim {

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
    ) implements Outcome {
        public Completed(Run run, Duration handlerDuration, Duration commitDuration) {
            this(run, handlerDuration, commitDuration, null);
        }
    }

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
    ) implements Outcome {
        public Retried {
            Objects.requireNonNull(error, "error");
        }

        public Retried(
            Run run,
            Duration handlerDuration,
            Duration commitDuration,
            Throwable error,
            boolean counted,
            @Nullable Instant nextRunAt
        ) {
            this(run, handlerDuration, commitDuration, error, counted, nextRunAt, null);
        }
    }

    /**
     * The task moved to the dead-letter table.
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
    ) implements Outcome {
        public DeadLettered {
            Objects.requireNonNull(error, "error");
        }

        public DeadLettered(
            Run run,
            Duration handlerDuration,
            Duration commitDuration,
            Throwable error,
            boolean exhausted
        ) {
            this(run, handlerDuration, commitDuration, error, exhausted, null);
        }
    }

    /** {@link Decision#later(Duration)} committed. */
    record Later(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        Duration delay,
        @Nullable String step
    ) implements Outcome {
        public Later {
            Objects.requireNonNull(delay, "delay");
        }

        public Later(Run run, Duration handlerDuration, Duration commitDuration, Duration delay) {
            this(run, handlerDuration, commitDuration, delay, null);
        }
    }

    /** {@link Decision#suspend(String)} committed. */
    record Suspended(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        @Nullable String reason,
        @Nullable String step
    ) implements Outcome {
        public Suspended(Run run, Duration handlerDuration, Duration commitDuration, @Nullable String reason) {
            this(run, handlerDuration, commitDuration, reason, null);
        }
    }

    /** {@link Decision#filtered(String)} committed. */
    record Filtered(
        Run run,
        Duration handlerDuration,
        Duration commitDuration,
        String reason,
        @Nullable String step
    ) implements Outcome {
        public Filtered {
            Objects.requireNonNull(reason, "reason");
        }

        public Filtered(Run run, Duration handlerDuration, Duration commitDuration, String reason) {
            this(run, handlerDuration, commitDuration, reason, null);
        }
    }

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
    ) implements Outcome {
        public LostClaim {
            Objects.requireNonNull(intended, "intended");
            Objects.requireNonNull(cause, "cause");
        }
    }
}
