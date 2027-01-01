package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

/**
 * Result of {@link TaskAdmin#revive(ReviveOptions)}.
 *
 * @param revived   how many dead letters were revived
 * @param nextRunAt suggested {@link ReviveOptions#startAt()} for the next page so chunks form one continuous ramp
 */
public record ReviveResult(int revived, Instant nextRunAt) {
    public ReviveResult {
        Objects.requireNonNull(nextRunAt, "nextRunAt");
    }
}
