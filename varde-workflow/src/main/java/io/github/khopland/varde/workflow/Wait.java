package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Predicate;

import io.github.khopland.varde.SpecResolver;

import org.jspecify.annotations.Nullable;

/** A single condition in a composite {@code awaitAny} workflow step. */
public sealed interface Wait {

    static <S> Wait signal(Class<S> signalType) {
        return new Signal<>(Objects.requireNonNull(signalType, "signalType"), null);
    }

    static <S> Wait signalWhere(Class<S> signalType, Predicate<? super S> filter) {
        return new Signal<>(
            Objects.requireNonNull(signalType, "signalType"),
            Objects.requireNonNull(filter, "filter")
        );
    }

    static Wait timer(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative");
        }
        return new Timer(duration);
    }

    static Wait until(Instant deadline) {
        return new Until(Objects.requireNonNull(deadline, "deadline"));
    }

    record Signal<S>(Class<S> signalType, @Nullable Predicate<? super S> filter) implements Wait {
        public Signal {
            Objects.requireNonNull(signalType, "signalType");
        }

        public String signalName() {
            return SpecResolver.resolveName(signalType);
        }
    }

    record Timer(Duration duration) implements Wait {
        public Timer {
            Objects.requireNonNull(duration, "duration");
        }
    }

    record Until(Instant deadline) implements Wait {
        public Until {
            Objects.requireNonNull(deadline, "deadline");
        }
    }
}
