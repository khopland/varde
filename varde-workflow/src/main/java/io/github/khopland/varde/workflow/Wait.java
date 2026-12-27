package io.github.khopland.varde.workflow;

import io.github.khopland.varde.extension.SpecResolver;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** One of the things that {@link Flow#awaitAny} waits for. */
@Experimental
public sealed interface Wait {

    static <S> Wait signal(Class<S> signalType) {
        return new Signal<>(signalType, null);
    }

    static <S> Wait signalWhere(Class<S> signalType, Predicate<? super S> filter) {
        return new Signal<>(signalType, filter);
    }

    static Wait timer(Duration duration) {
        Checks.notNegative(duration, "duration");
        return new Timer(now -> now.plus(duration));
    }

    static Wait until(Instant deadline) {
        Objects.requireNonNull(deadline, "deadline");
        return new Timer(_ -> deadline);
    }

    record Signal<S>(Class<S> signalType, @Nullable Predicate<? super S> filter) implements Wait {
        String signalName() {
            return SpecResolver.resolveName(signalType);
        }

        boolean accepts(@Nullable Object payload) {
            return filter == null || filter.test(signalType.cast(payload));
        }
    }

    /** {@code end} says when a wait that starts at a time is over. */
    record Timer(UnaryOperator<Instant> end) implements Wait {}
}
