package io.github.khopland.varde;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryPolicyTest {

    @Test
    void fluentBuildersConfigureBackoffAndLimits() {
        RetryPolicy exp = RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofMinutes(30));
        assertThat(exp.initialDelay()).isEqualTo(Duration.ofSeconds(10));
        assertThat(exp.maxDelay()).isEqualTo(Duration.ofMinutes(30));
        assertThat(exp.maxAttempts()).isEqualTo(RetryPolicy.FOREVER);
        assertThat(exp.budget()).isEqualTo(Duration.ofDays(7));
        assertThat(exp.isForever()).isFalse();

        RetryPolicy limited = exp.attempts(4).withMultiplier(3.0).withJitter(0.1);
        assertThat(limited.maxAttempts()).isEqualTo(4);
        assertThat(limited.budget()).isNull();
        assertThat(limited.multiplier()).isEqualTo(3.0);
        assertThat(limited.jitter()).isEqualTo(0.1);

        RetryPolicy budgeted = limited.giveUpAfter(Duration.ofHours(2));
        assertThat(budgeted.maxAttempts()).isEqualTo(RetryPolicy.FOREVER);
        assertThat(budgeted.budget()).isEqualTo(Duration.ofHours(2));

        RetryPolicy forever = budgeted.forever();
        assertThat(forever.isForever()).isTrue();
        assertThat(forever.budget()).isNull();

        assertThatThrownBy(() -> RetryPolicy.standard().giveUpAfter(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);

        RetryPolicy builderBudget = RetryPolicy.builder().giveUpAfter(Duration.ofHours(6)).build();
        assertThat(builderBudget.maxAttempts()).isEqualTo(RetryPolicy.FOREVER);
        assertThat(builderBudget.budget()).isEqualTo(Duration.ofHours(6));
        assertThat(builderBudget.isForever()).isFalse();

        RetryPolicy builderForever = RetryPolicy.builder().giveUpAfter(Duration.ofHours(1)).forever().build();
        assertThat(builderForever.maxAttempts()).isEqualTo(RetryPolicy.FOREVER);
        assertThat(builderForever.budget()).isNull();
        assertThat(builderForever.isForever()).isTrue();

        assertThatThrownBy(() -> RetryPolicy.builder().giveUpAfter(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void keepsEveryDurationThatCanBeStored() {
        // A node that starts compares them with what an earlier version stored
        Duration storable = Duration.ofMillis(Long.MAX_VALUE);
        RetryPolicy policy = RetryPolicy.exponential(Duration.ofDays(40_000), storable).giveUpAfter(Duration.ofDays(365_000));
        assertThat(policy.initialDelay()).isEqualTo(Duration.ofDays(40_000));
        assertThat(policy.maxDelay()).isEqualTo(storable);
        assertThat(policy.budget()).isEqualTo(Duration.ofDays(365_000));
        assertThat(policy.withBackoff(Duration.ZERO, Duration.ofSeconds(Long.MAX_VALUE)).maxDelay()).isEqualTo(storable);
    }

    @Test
    void classifiesExceptionsAcrossCauseChainWithDeadLetterPrecedence() {
        RetryPolicy policy = RetryPolicy.standard()
            .deadLetterAt(IllegalArgumentException.class)
            .deadLetterWhen(t -> t instanceof IllegalStateException && "bad-400".equals(t.getMessage()))
            .notCounting(SocketTimeoutException.class)
            .notCountingWhen(t -> t instanceof IOException && "rate-429".equals(t.getMessage()));

        // Direct matches
        assertThat(policy.classify(new IllegalArgumentException("bad input")))
            .isEqualTo(RetryPolicy.FailureKind.DEAD_LETTER);
        assertThat(policy.classify(new IllegalStateException("bad-400")))
            .isEqualTo(RetryPolicy.FailureKind.DEAD_LETTER);
        assertThat(policy.classify(new IllegalStateException("other")))
            .isEqualTo(RetryPolicy.FailureKind.COUNTED);
        assertThat(policy.classify(new SocketTimeoutException("timeout")))
            .isEqualTo(RetryPolicy.FailureKind.NOT_COUNTED);
        assertThat(policy.classify(new IOException("rate-429")))
            .isEqualTo(RetryPolicy.FailureKind.NOT_COUNTED);

        // Nested cause chain
        Throwable wrappedTimeout = new RuntimeException("outer", new SocketTimeoutException("inner"));
        assertThat(policy.classify(wrappedTimeout)).isEqualTo(RetryPolicy.FailureKind.NOT_COUNTED);

        // Dead-letter wins over notCounting when both appear in the same cause chain
        Throwable both = new RuntimeException("outer",
            new SocketTimeoutException("timeout").initCause(new IllegalArgumentException("bad")));
        assertThat(policy.classify(both)).isEqualTo(RetryPolicy.FailureKind.DEAD_LETTER);

        // Throwing predicate is ignored safely rather than propagating
        RetryPolicy faultyPredicate = RetryPolicy.standard()
            .deadLetterWhen(_ -> {
                throw new NullPointerException("predicate bug");
            })
            .notCounting(SocketTimeoutException.class);
        assertThat(faultyPredicate.classify(new SocketTimeoutException("ok")))
            .isEqualTo(RetryPolicy.FailureKind.NOT_COUNTED);
    }

    @Test
    void typeBasedRulesPreserveEquality() {
        RetryPolicy a = RetryPolicy.standard().deadLetterAt(IllegalArgumentException.class).notCounting(IOException.class);
        RetryPolicy b = RetryPolicy.standard().deadLetterAt(IllegalArgumentException.class).notCounting(IOException.class);
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }
}
