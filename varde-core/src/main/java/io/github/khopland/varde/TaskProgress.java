package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * What a running task last said about how far it has come, with {@link Task#reportProgress(int, String)}.
 *
 * @param percent from 0 to 100
 * @param detail what it does now, if it said
 * @param reportedAt when it said so, by the clock of the node that runs it
 */
public record TaskProgress(int percent, @Nullable String detail, Instant reportedAt) {

    public TaskProgress {
        Checks.atLeast(0, percent, "percent");
        if (percent > 100) {
            throw new IllegalArgumentException("percent must be at most 100, not " + percent);
        }
        Objects.requireNonNull(reportedAt, "reportedAt");
    }
}
