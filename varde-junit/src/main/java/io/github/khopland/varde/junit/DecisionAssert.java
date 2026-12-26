package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.Decision;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a handler {@link Decision}.
 */
public final class DecisionAssert extends AbstractAssert<DecisionAssert, Decision> {

    DecisionAssert(@Nullable Decision actual) {
        super(actual, DecisionAssert.class);
    }

    private Decision decision() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    public DecisionAssert isSuccess() {
        Decision d = decision();
        if (!(d instanceof Decision.Success)) {
            failWithMessage("Expected Decision.Success, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isSuccessWithDetail(String expectedDetail) {
        Objects.requireNonNull(expectedDetail, "expectedDetail");
        Decision d = decision();
        if (!(d instanceof Decision.Success(var detail)) || !expectedDetail.equals(detail)) {
            failWithMessage("Expected Decision.Success(detail='%s'), but was %s", expectedDetail, d);
        }
        return this;
    }

    public DecisionAssert isFiltered() {
        Decision d = decision();
        if (!(d instanceof Decision.Filtered)) {
            failWithMessage("Expected Decision.Filtered, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isFilteredWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        Decision d = decision();
        if (!(d instanceof Decision.Filtered(var reason)) || !expectedReason.equals(reason)) {
            failWithMessage("Expected Decision.Filtered(reason='%s'), but was %s", expectedReason, d);
        }
        return this;
    }

    public DecisionAssert isRetry() {
        Decision d = decision();
        if (!(d instanceof Decision.Retry)) {
            failWithMessage("Expected Decision.Retry, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isRetryWithCause(Class<? extends Throwable> causeType) {
        Objects.requireNonNull(causeType, "causeType");
        Decision d = decision();
        if (!(d instanceof Decision.Retry(var cause, _, _)) || !causeType.isInstance(cause)) {
            failWithMessage("Expected Decision.Retry with cause of type <%s>, but was %s", causeType.getName(), d);
        }
        return this;
    }

    public DecisionAssert isRetryWithCause(Class<? extends Throwable> causeType, String messageSubstring) {
        Objects.requireNonNull(causeType, "causeType");
        Objects.requireNonNull(messageSubstring, "messageSubstring");
        Decision d = decision();
        if (!(d instanceof Decision.Retry(var cause, _, _)) || !causeType.isInstance(cause)
            || cause.getMessage() == null || !cause.getMessage().contains(messageSubstring)) {
            failWithMessage("Expected Decision.Retry with cause <%s> containing '%s', but was %s",
                causeType.getName(), messageSubstring, d);
        }
        return this;
    }

    public DecisionAssert isRetryAfter(Duration expectedDelay) {
        Objects.requireNonNull(expectedDelay, "expectedDelay");
        Decision d = decision();
        if (!(d instanceof Decision.Retry(_, var retryAfter, _)) || !expectedDelay.equals(retryAfter)) {
            failWithMessage("Expected Decision.Retry with retryAfter=%s, but was %s", expectedDelay, d);
        }
        return this;
    }

    public DecisionAssert isUncountedRetry() {
        Decision d = decision();
        if (!(d instanceof Decision.Retry(_, _, var counted)) || counted) {
            failWithMessage("Expected an uncounted Decision.Retry, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isCountedRetry() {
        Decision d = decision();
        if (!(d instanceof Decision.Retry(_, _, var counted)) || !counted) {
            failWithMessage("Expected a counted Decision.Retry, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isDeadLetter() {
        Decision d = decision();
        if (!(d instanceof Decision.DeadLetter)) {
            failWithMessage("Expected Decision.DeadLetter, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isDeadLetterWithCause(Class<? extends Throwable> causeType) {
        Objects.requireNonNull(causeType, "causeType");
        Decision d = decision();
        if (!(d instanceof Decision.DeadLetter(var cause)) || !causeType.isInstance(cause)) {
            failWithMessage("Expected Decision.DeadLetter with cause of type <%s>, but was %s", causeType.getName(), d);
        }
        return this;
    }

    public DecisionAssert isDeadLetterWithCause(Class<? extends Throwable> causeType, String messageSubstring) {
        Objects.requireNonNull(causeType, "causeType");
        Objects.requireNonNull(messageSubstring, "messageSubstring");
        Decision d = decision();
        if (!(d instanceof Decision.DeadLetter(var cause)) || !causeType.isInstance(cause)
            || cause.getMessage() == null || !cause.getMessage().contains(messageSubstring)) {
            failWithMessage("Expected Decision.DeadLetter with cause <%s> containing '%s', but was %s",
                causeType.getName(), messageSubstring, d);
        }
        return this;
    }

    public DecisionAssert isLater() {
        Decision d = decision();
        if (!(d instanceof Decision.Later)) {
            failWithMessage("Expected Decision.Later, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isLater(Duration expectedDelay) {
        Objects.requireNonNull(expectedDelay, "expectedDelay");
        Decision d = decision();
        if (!(d instanceof Decision.Later(var delay)) || !expectedDelay.equals(delay)) {
            failWithMessage("Expected Decision.Later(%s), but was %s", expectedDelay, d);
        }
        return this;
    }

    public DecisionAssert isSuspended() {
        Decision d = decision();
        if (!(d instanceof Decision.Suspend)) {
            failWithMessage("Expected Decision.Suspend, but was %s", d);
        }
        return this;
    }

    public DecisionAssert isSuspendedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        Decision d = decision();
        if (!(d instanceof Decision.Suspend(var reason)) || !expectedReason.equals(reason)) {
            failWithMessage("Expected Decision.Suspend(reason='%s'), but was %s", expectedReason, d);
        }
        return this;
    }

    public DecisionAssert isCancelled() {
        Decision d = decision();
        if (!(d instanceof Decision.Cancelled)) {
            failWithMessage("Expected Decision.Cancelled, but was %s", d);
        }
        return this;
    }
}
