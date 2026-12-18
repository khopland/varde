package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Policy for automatically reviving dead-lettered tasks back to the queue after a delay.
 *
 * <p>Housekeeping checks dead letters for topics with an auto-revive policy and revives any task
 * whose {@code dead_at} is at least {@link #after()} old, up to {@link #maxRevives()} automatic
 * revivals per task (or unlimited when {@link #maxRevives()} is {@code null}). Paused topics are
 * skipped. A manual operator revive resets the automatic revival counter.
 *
 * <p>Stored in {@code varde.topic}: bump {@link TopicOptions#settingsVersion()} when changing it on
 * an existing topic.
 *
 * @param after      minimum time a task must spend in {@code varde.dead_letter} before automatic
 *                   revival (at least 1 second)
 * @param maxRevives maximum number of automatic revivals before the task stays in
 *                   {@code varde.dead_letter} until an operator acts, or {@code null} for no cap
 */
public record DeadLetterAutoRevive(
    Duration after,
    @Nullable Integer maxRevives
) {

    public static final Duration MIN_AFTER = Duration.ofSeconds(1);

    public DeadLetterAutoRevive {
        Objects.requireNonNull(after, "after");
        if (after.compareTo(MIN_AFTER) < 0) {
            throw new IllegalArgumentException("after must be >= 1 second");
        }
        if (maxRevives != null && maxRevives < 1) {
            throw new IllegalArgumentException("maxRevives must be >= 1 when set");
        }
    }

    /** Automatically revives dead letters after {@code after}, up to {@code maxRevives} times. */
    public static DeadLetterAutoRevive after(Duration after, int maxRevives) {
        return new DeadLetterAutoRevive(after, maxRevives);
    }

    /** Automatically revives dead letters after {@code after} with no revival cap. */
    public static DeadLetterAutoRevive forever(Duration after) {
        return new DeadLetterAutoRevive(after, null);
    }

    /** Returns a copy with {@link #after()} replaced. */
    public DeadLetterAutoRevive withAfter(Duration after) {
        return new DeadLetterAutoRevive(after, maxRevives);
    }

    /** Returns a copy with {@link #maxRevives()} replaced ({@code null} removes the cap). */
    public DeadLetterAutoRevive withMaxRevives(@Nullable Integer maxRevives) {
        return new DeadLetterAutoRevive(after, maxRevives);
    }
}
