package io.github.khopland.varde.junit;

import java.util.Objects;

import io.github.khopland.varde.BatchSummary;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a {@link BatchSummary}.
 */
public final class BatchSummaryAssert extends AbstractAssert<BatchSummaryAssert, BatchSummary> {

    BatchSummaryAssert(@Nullable BatchSummary actual) {
        super(actual, BatchSummaryAssert.class);
    }

    private BatchSummary summary() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    public BatchSummaryAssert hasName(String expectedName) {
        Objects.requireNonNull(expectedName, "expectedName");
        BatchSummary s = summary();
        if (!expectedName.equals(s.name())) {
            failWithMessage("Expected batch summary #%d to have name '%s', but was '%s'",
                s.batchId(), expectedName, s.name());
        }
        return this;
    }

    public BatchSummaryAssert allSucceeded() {
        BatchSummary s = summary();
        if (!s.allSucceeded()) {
            failWithMessage("Expected all %d member(s) of batch #%d ('%s') to succeed, but got %s",
                s.total(), s.batchId(), s.name(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasTotal(int expected) {
        BatchSummary s = summary();
        if (s.total() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have total=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.total(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasSucceeded(int expected) {
        BatchSummary s = summary();
        if (s.succeeded() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have succeeded=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.succeeded(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasDeadLettered(int expected) {
        BatchSummary s = summary();
        if (s.deadLettered() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have deadLettered=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.deadLettered(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasCancelled(int expected) {
        BatchSummary s = summary();
        if (s.cancelled() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have cancelled=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.cancelled(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasFiltered(int expected) {
        BatchSummary s = summary();
        if (s.filtered() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have filtered=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.filtered(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasExpired(int expected) {
        BatchSummary s = summary();
        if (s.expired() != expected) {
            failWithMessage("Expected batch summary #%d ('%s') to have expired=%d, but had %d (%s)",
                s.batchId(), s.name(), expected, s.expired(), s);
        }
        return this;
    }

    public BatchSummaryAssert hasCounts(int succeeded, int deadLettered, int cancelled, int filtered, int expired) {
        BatchSummary s = summary();
        if (s.succeeded() != succeeded || s.deadLettered() != deadLettered || s.cancelled() != cancelled
            || s.filtered() != filtered || s.expired() != expired) {
            failWithMessage("Expected batch summary #%d ('%s') counts [succeeded=%d, deadLettered=%d, cancelled=%d, filtered=%d, expired=%d], "
                    + "but got [succeeded=%d, deadLettered=%d, cancelled=%d, filtered=%d, expired=%d]",
                s.batchId(), s.name(), succeeded, deadLettered, cancelled, filtered, expired,
                s.succeeded(), s.deadLettered(), s.cancelled(), s.filtered(), s.expired());
        }
        return this;
    }
}
