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

    int cancel(long... taskIds);

    Optional<Long> replay(long taskId, Instant completedAt);

    List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit);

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
