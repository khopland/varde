package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Administrative and inspection operations with typed {@link TopicRef} overloads.
 */
public interface VardeAdmin {

    TopicStats stats(TopicRef<?> topic);

    TopicStats stats(String topic);

    List<DeadLetterTask> deadLetters(TopicRef<?> topic, int limit);

    List<DeadLetterTask> deadLetters(String topic, int limit);

    int reviveDeadLetters(long... taskIds);

    /**
     * Replaces a dead-lettered task's payload (validated with the topic's {@link PayloadCodec})
     * and revives it into the ready queue with fresh retry attempts.
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter of {@code topic}
     */
    <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload);

    /** Discards dead letters cleanly into {@code varde.task_outcome} with outcome {@link Outcome#DISCARDED}. */
    int discardDeadLetters(long... taskIds);

    /** Promotes scheduled or retrying tasks immediately to ready state. */
    int runNow(long... taskIds);

    int cancel(long... taskIds);

    /** Pauses claiming for a topic cluster-wide; returns false if already paused or unknown. */
    boolean pause(TopicRef<?> topic);

    boolean pause(String topic);

    /** Resumes claiming for a paused topic cluster-wide and wakes workers; returns false if not paused. */
    boolean resume(TopicRef<?> topic);

    boolean resume(String topic);

    Optional<Long> replay(long taskId, Instant completedAt);

    List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit);

    /** Looks up a task by id across active/ready/scheduled queue, dead letters, and outcomes. */
    Optional<TaskSummary> find(long taskId);

    /** Searches tasks across every topic by exact identifier, newest task id first. */
    List<TaskSummary> searchByIdentifier(String identifier, int limit);

    /** Lists all topics registered in the store, including pause state and whether this node processes them. */
    List<TopicInfo> topics();

    /** Lists registered worker nodes (active and recently stopped) ordered by id descending. */
    List<NodeInfo> nodes();

    /** Lists currently active tasks on a topic, including progress and cancel-request state. */
    List<ActiveTaskInfo> activeTasks(TopicRef<?> topic, int limit);

    List<ActiveTaskInfo> activeTasks(String topic, int limit);

    /** Single-query queue depth and oldest-task age snapshot for every topic in the store. */
    List<TopicQueueSnapshot> queueSnapshots();

    record TopicStats(long ready, long active, long scheduled, long deadLetter) {}

    /** Point-in-time queue counts and SLA ages for one topic. */
    record TopicQueueSnapshot(
        String topic,
        long ready,
        long active,
        long scheduled,
        long deadLetter,
        long failing,
        @Nullable Instant oldestReadyAt,
        @Nullable Instant oldestFailingAt,
        Instant takenAt
    ) {}

    /** Unified task inspection view across queue, dead letters, and completed outcomes. */
    record TaskSummary(
        long taskId,
        String topic,
        String identifier,
        String state,
        int claims,
        int failures,
        @Nullable String groupKey,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant createdAt,
        @Nullable Instant completedAt,
        @Nullable String lastError,
        @Nullable Integer progress,
        @Nullable String progressMessage
    ) {}

    /** Topic metadata and cluster-wide pause status. */
    record TopicInfo(
        String name,
        Ordering ordering,
        boolean blockLaneOnDeadLetter,
        int maxActivePerGroup,
        int succeededRetentionDays,
        @Nullable Instant pausedAt,
        boolean processingLocally
    ) {
        public boolean paused() {
            return pausedAt != null;
        }
    }

    /** Worker node lease and liveness snapshot from {@code varde.node}. */
    record NodeInfo(
        long id,
        String name,
        Instant startedAt,
        Instant heartbeatAt,
        Instant expiresAt,
        @Nullable Instant stoppedAt,
        boolean alive
    ) {}

    /** Live active task row with progress and cancel-request telemetry. */
    record ActiveTaskInfo(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        @Nullable String nodeName,
        Instant createdAt,
        @Nullable Integer progress,
        @Nullable String progressMessage,
        @Nullable Instant progressAt,
        @Nullable Instant cancelRequestedAt
    ) {}

    @SuppressWarnings("ArrayRecordComponent")
    record DeadLetterTask(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        Instant createdAt,
        Instant deadAt,
        String contentType,
        byte @Nullable [] payload,
        Map<String, String> headers,
        @Nullable String lastError
    ) {}

    record CompletedTask(
        long taskId,
        String topic,
        String identifier,
        Outcome outcome,
        int claims,
        int failures,
        Instant createdAt,
        Instant completedAt,
        @Nullable String lastError
    ) {}

    enum Outcome {
        SUCCEEDED,
        CANCELLED,
        EXPIRED,
        DISCARDED,
        /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
        FILTERED;

        public static Outcome fromCode(short code) {
            return switch (code) {
                case 1 -> SUCCEEDED;
                case 2 -> CANCELLED;
                case 3 -> EXPIRED;
                case 4 -> DISCARDED;
                case 5 -> FILTERED;
                default -> throw new IllegalArgumentException("Unknown outcome code: " + code);
            };
        }
    }
}
