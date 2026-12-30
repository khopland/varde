package io.github.khopland.varde.junit;

import java.util.Objects;

import io.github.khopland.varde.BatchInfo;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a {@link BatchInfo}.
 */
public final class BatchAssert extends AbstractAssert<BatchAssert, BatchInfo> {

    private final @Nullable VardeAssert parent;

    BatchAssert(@Nullable BatchInfo actual, @Nullable VardeAssert parent) {
        super(actual, BatchAssert.class);
        this.parent = parent;
    }

    private BatchInfo batch() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    public BatchAssert isOpen() {
        return hasState(BatchInfo.State.OPEN);
    }

    public BatchAssert isSealed() {
        return hasState(BatchInfo.State.SEALED);
    }

    public BatchAssert isCompleted() {
        return hasState(BatchInfo.State.COMPLETED);
    }

    public BatchAssert isCancelled() {
        return hasState(BatchInfo.State.CANCELLED);
    }

    private BatchAssert hasState(BatchInfo.State expected) {
        BatchInfo b = batch();
        if (b.state() != expected) {
            failWithMessage("Expected batch #%d ('%s') to be <%s>, but was <%s> (%s)",
                b.batchId(), b.name(), expected, b.state(), b);
        }
        return this;
    }

    public BatchAssert hasName(String expectedName) {
        Objects.requireNonNull(expectedName, "expectedName");
        BatchInfo b = batch();
        if (!expectedName.equals(b.name())) {
            failWithMessage("Expected batch #%d to have name '%s', but was '%s'",
                b.batchId(), expectedName, b.name());
        }
        return this;
    }

    public BatchAssert hasKey(@Nullable String expectedKey) {
        BatchInfo b = batch();
        if (!Objects.equals(expectedKey, b.key())) {
            failWithMessage("Expected batch #%d ('%s') to have key '%s', but was '%s'",
                b.batchId(), b.name(), expectedKey, b.key());
        }
        return this;
    }

    public BatchAssert hasTotal(int expected) {
        BatchInfo b = batch();
        if (b.total() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have total=%d, but had total=%d (%s)",
                b.batchId(), b.name(), expected, b.total(), b);
        }
        return this;
    }

    public BatchAssert hasPending(int expected) {
        BatchInfo b = batch();
        if (b.pending() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have pending=%d, but had pending=%d (%s)",
                b.batchId(), b.name(), expected, b.pending(), b);
        }
        return this;
    }

    public BatchAssert hasSucceeded(int expected) {
        BatchInfo b = batch();
        if (b.succeeded() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have succeeded=%d, but had succeeded=%d (%s)",
                b.batchId(), b.name(), expected, b.succeeded(), b);
        }
        return this;
    }

    public BatchAssert hasDeadLettered(int expected) {
        BatchInfo b = batch();
        if (b.deadLettered() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have deadLettered=%d, but had deadLettered=%d (%s)",
                b.batchId(), b.name(), expected, b.deadLettered(), b);
        }
        return this;
    }

    public BatchAssert hasCancelled(int expected) {
        BatchInfo b = batch();
        if (b.cancelled() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have cancelled=%d, but had cancelled=%d (%s)",
                b.batchId(), b.name(), expected, b.cancelled(), b);
        }
        return this;
    }

    public BatchAssert hasFiltered(int expected) {
        BatchInfo b = batch();
        if (b.filtered() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have filtered=%d, but had filtered=%d (%s)",
                b.batchId(), b.name(), expected, b.filtered(), b);
        }
        return this;
    }

    public BatchAssert hasExpired(int expected) {
        BatchInfo b = batch();
        if (b.expired() != expected) {
            failWithMessage("Expected batch #%d ('%s') to have expired=%d, but had expired=%d (%s)",
                b.batchId(), b.name(), expected, b.expired(), b);
        }
        return this;
    }

    /** Asserts that the batch is {@link BatchInfo.State#COMPLETED} with all members succeeded and none pending. */
    public BatchAssert allSucceeded() {
        isCompleted();
        BatchInfo b = batch();
        if (b.pending() != 0 || b.succeeded() != b.total()) {
            failWithMessage("Expected all %d member(s) of batch #%d ('%s') to succeed, but got %s",
                b.total(), b.batchId(), b.name(), b);
        }
        return this;
    }

    public BatchAssert hasCounts(int succeeded, int deadLettered, int cancelled, int filtered, int expired) {
        BatchInfo b = batch();
        if (b.succeeded() != succeeded || b.deadLettered() != deadLettered || b.cancelled() != cancelled
            || b.filtered() != filtered || b.expired() != expired) {
            failWithMessage("Expected batch #%d ('%s') counts [succeeded=%d, deadLettered=%d, cancelled=%d, filtered=%d, expired=%d], "
                    + "but got [succeeded=%d, deadLettered=%d, cancelled=%d, filtered=%d, expired=%d]",
                b.batchId(), b.name(), succeeded, deadLettered, cancelled, filtered, expired,
                b.succeeded(), b.deadLettered(), b.cancelled(), b.filtered(), b.expired());
        }
        return this;
    }

    /** Navigates to {@link BatchSummaryAssert} for this batch's {@link BatchInfo#summary()}. */
    public BatchSummaryAssert summary() {
        return new BatchSummaryAssert(batch().summary());
    }

    /** Returns to the parent {@link VardeAssert} when navigated via {@link VardeAssert#batch(long)}. */
    public VardeAssert and() {
        if (parent == null) {
            throw new IllegalStateException("and() is only available when navigated from VardeAssert.batch(long)");
        }
        return parent;
    }
}
