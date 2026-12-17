package io.github.khopland.varde.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Predicate;

import io.github.khopland.varde.SpecResolver;

/** One condition of {@link Flow#awaitAny(Wait...)}: a signal, a timer, a deadline, or a child workflow. */
public sealed interface Wait {

    /** Any signal of {@code signalType}. */
    static <S> Wait signal(Class<S> signalType) {
        return new Signal<>(signalType, _ -> true);
    }

    /**
     * A signal of {@code signalType} whose payload passes {@code predicate}; signals that do not pass stay in the inbox
     * for a later wait. The predicate must be deterministic: it only decides which signal is taken the first time.
     */
    static <S> Wait signalWhere(Class<S> signalType, Predicate<? super S> predicate) {
        return new Signal<>(signalType, predicate);
    }

    /** Times out {@code duration} after the wait was first reached. */
    static Wait timer(Duration duration) {
        return new Timer(duration);
    }

    /** Times out at {@code deadline} on the engine clock. */
    static Wait until(Instant deadline) {
        return new Deadline(deadline);
    }

    /** Completes when the child workflow run reaches any terminal status. */
    static <O> Wait child(ChildHandle<O> handle) {
        return new Child<>(handle);
    }

    record Signal<S>(Class<S> signalType, String signalName, Predicate<? super S> predicate) implements Wait {
        public Signal {
            Objects.requireNonNull(signalType, "signalType");
            Objects.requireNonNull(signalName, "signalName");
            Objects.requireNonNull(predicate, "predicate");
        }

        public Signal(Class<S> signalType, Predicate<? super S> predicate) {
            this(signalType, SpecResolver.resolveName(Objects.requireNonNull(signalType, "signalType")), predicate);
        }
    }

    record Timer(Duration duration) implements Wait {
        public Timer {
            Objects.requireNonNull(duration, "duration");
            if (duration.isNegative()) {
                throw new IllegalArgumentException("duration must be >= 0");
            }
        }
    }

    record Deadline(Instant instant) implements Wait {
        public Deadline {
            Objects.requireNonNull(instant, "instant");
        }
    }

    record Child<O>(ChildHandle<O> handle) implements Wait {
        public Child {
            Objects.requireNonNull(handle, "handle");
        }
    }
}
