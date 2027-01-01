package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.VardeException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class EngineSupportTest {

    @ParameterizedTest
    @CsvSource({
        "PT-1S, 0", "PT0S, 0", "PT0.000000001S, 1", "PT0.000001S, 1", "PT0.000001999S, 1", "PT1.5S, 1500000",
        "P3650D, 315360000000000", "P3651D, 315360000000000", "PT2562047788015215H, 315360000000000"
    })
    void aDelayInMicrosecondsIsBetweenZeroAndTenYears(Duration delay, long micros) {
        assertThat(EngineSupport.micros(delay)).isEqualTo(micros);
    }

    @Test
    void cutsTextThatIsTooLongAndLeavesOutWhatPostgresRefuses() {
        assertThat(EngineSupport.formatText("a\0b")).isEqualTo("ab");
        assertThat(EngineSupport.formatText("x".repeat(2000))).hasSize(2000);
        assertThat(EngineSupport.formatText("x".repeat(2001))).hasSize(2000);
        assertThat(EngineSupport.formatError(null, new IllegalStateException("no stock"))).isEqualTo("java.lang.IllegalStateException: no stock");
        assertThat(EngineSupport.formatError("pay", new IllegalStateException())).isEqualTo("[step:pay] java.lang.IllegalStateException");
    }

    @Test
    void refusesNulWhereverItIs() {
        for (String text : List.of("\0a", "a\0", "\0")) {
            assertThatThrownBy(() -> EngineSupport.validateNoNul(text, "identifier")).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("identifier must not contain NUL characters");
        }
        assertThatNoException().isThrownBy(() -> EngineSupport.validateNoNul("a", "identifier"));
    }

    @Test
    void onlyAFailureOfTheJvmIsFatal() {
        OutOfMemoryError fatal = new OutOfMemoryError("simulated");
        assertThatThrownBy(() -> EngineSupport.rethrowFatal(fatal)).isSameAs(fatal);
        assertThatThrownBy(() -> EngineSupport.asException(fatal)).isSameAs(fatal);
        assertThatNoException().isThrownBy(() -> EngineSupport.rethrowFatal(new StackOverflowError()));

        Exception own = new IllegalStateException();
        assertThat(EngineSupport.asException(own)).isSameAs(own);
        Error error = new AssertionError("simulated");
        assertThat(EngineSupport.asException(error)).isInstanceOf(VardeException.class).hasMessage(error.toString()).hasCause(error);
    }

    @Test
    void anObserverFailsNothing() {
        assertThat(EngineSupport.observed("fallback", () -> "answer")).isEqualTo("answer");
        assertThat(EngineSupport.<String>observed("fallback", () -> {
            throw new OutOfMemoryError("simulated");
        })).isEqualTo("fallback");
        boolean[] called = new boolean[1];
        EngineSupport.observe(() -> called[0] = true);
        assertThat(called[0]).isTrue();
        assertThatNoException().isThrownBy(() -> EngineSupport.observe(() -> {
            throw new IllegalStateException("simulated");
        }));
    }

    @Test
    void looksForTheSqlStateOfTheCause() {
        assertThat(EngineSupport.hasSqlState(new VardeException("x", new SQLException("y", "23505")), "23505")).isTrue();
        assertThat(EngineSupport.hasSqlState(new VardeException("x", new SQLException("y", "23503")), "23505")).isFalse();
        assertThat(EngineSupport.hasSqlState(new VardeException("x", new IllegalStateException()), "23505")).isFalse();
    }

    @Test
    void anInterruptEndsASleepAndIsKept() {
        Thread.currentThread().interrupt();
        long start = System.nanoTime();
        EngineSupport.sleepQuietly(60_000);
        assertThat(Thread.interrupted()).isTrue();
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(30));

        long again = System.nanoTime();
        EngineSupport.sleepQuietly(20);
        assertThat(Duration.ofNanos(System.nanoTime() - again)).isGreaterThanOrEqualTo(Duration.ofMillis(19));
    }

    @Test
    void whatStepsGaveAndSignalsBroughtIsNotForOthersToSee() {
        Map<String, String> plain = Map.of("trace", "t");
        assertThat(EngineSupport.visible(plain)).isSameAs(plain);
        for (String secret : List.of(OnceResults.KEY, Signals.KEY)) {
            assertThat(EngineSupport.visible(Map.of("trace", "t", secret, "x"))).isEqualTo(plain);
        }
        assertThat(EngineSupport.visible(Map.of("trace", "t", OnceResults.KEY, "x", Signals.KEY, "x"))).isEqualTo(plain);
    }
}
