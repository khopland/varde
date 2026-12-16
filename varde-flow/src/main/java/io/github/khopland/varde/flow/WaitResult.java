package io.github.khopland.varde.flow;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** How {@link Flow#awaitAny(Wait...)} ended, for exhaustive pattern matching. */
public sealed interface WaitResult {

    /** A signal arrived. */
    record Signalled(SignalRef<?> ref, @Nullable Object rawPayload) implements WaitResult {
        public Signalled {
            Objects.requireNonNull(ref, "ref");
        }

        /** True if the signal is {@code expected}. */
        public boolean is(SignalRef<?> expected) {
            return ref.equals(Objects.requireNonNull(expected, "expected"));
        }

        /**
         * The payload, typed by {@code expected}.
         *
         * @throws IllegalArgumentException if the signal is not {@code expected}
         */
        @SuppressWarnings("unchecked")
        public <S> @Nullable S payload(SignalRef<S> expected) {
            if (!is(expected)) {
                throw new IllegalArgumentException("Expected signal '" + expected.name() + "' but got '" + ref.name() + "'");
            }
            return (S) rawPayload;
        }
    }

    /** A timer or deadline of the wait passed first. */
    record TimedOut(Instant at) implements WaitResult {
        public TimedOut {
            Objects.requireNonNull(at, "at");
        }
    }

    /** A child workflow reached a terminal status first. */
    record ChildFinished(ChildHandle<?> handle, RunOutcome<?> rawOutcome) implements WaitResult {
        public ChildFinished {
            Objects.requireNonNull(handle, "handle");
            Objects.requireNonNull(rawOutcome, "rawOutcome");
        }

        /** True if the finished child is {@code expected}. */
        public boolean is(ChildHandle<?> expected) {
            return handle.equals(Objects.requireNonNull(expected, "expected"));
        }

        /**
         * The child's outcome, typed by {@code expected}.
         *
         * @throws IllegalArgumentException if the finished child is not {@code expected}
         */
        @SuppressWarnings("unchecked")
        public <O> RunOutcome<O> outcome(ChildHandle<O> expected) {
            if (!is(expected)) {
                throw new IllegalArgumentException("Expected child '" + expected + "' but got '" + handle + "'");
            }
            return (RunOutcome<O>) rawOutcome;
        }
    }
}
