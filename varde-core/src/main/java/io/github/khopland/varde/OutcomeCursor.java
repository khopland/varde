package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

/** Keyset position in {@link TopicAdmin#outcomes}: the row to continue after, in newest-first order. */
public record OutcomeCursor(Instant completedAt, long taskId) {

    public OutcomeCursor {
        Objects.requireNonNull(completedAt, "completedAt");
    }

    public static OutcomeCursor of(CompletedTask last) {
        return new OutcomeCursor(last.completedAt(), last.taskId());
    }
}
