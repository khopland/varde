package io.github.khopland.varde.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Predicate;

/** One condition of {@link Flow#awaitAny(Wait...)}: a signal, a timer or a deadline. */
public sealed interface Wait {

    /** Any signal named by {@code ref}. */
    static <S> Wait signal(SignalRef<S> ref) {
        return new Signal<>(ref, _ -> true);
    }

    /**
     * A signal named by {@code ref} whose payload passes {@code predicate}; signals that do not pass stay in the inbox
     * for a later wait. The predicate must be deterministic: it only decides which signal is taken the first time.
     */
    static <S> Wait signalWhere(SignalRef<S> ref, Predicate<? super S> predicate) {
        return new Signal<>(ref, predicate);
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

    record Signal<S>(SignalRef<S> ref, Predicate<? super S> predicate) implements Wait {
        public Signal {
            Objects.requireNonNull(ref, "ref");
            Objects.requireNonNull(predicate, "predicate");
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
