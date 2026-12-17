package io.github.khopland.varde.flow;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.SpecResolver;

import org.jspecify.annotations.Nullable;

/** How {@link Flow#awaitAny(Wait...)} ended, for exhaustive pattern matching. */
public sealed interface WaitResult {

    /** A signal arrived. */
    record Signalled(Class<?> signalType, String signalName, @Nullable Object rawPayload) implements WaitResult {
        public Signalled {
            Objects.requireNonNull(signalType, "signalType");
            Objects.requireNonNull(signalName, "signalName");
        }

        /** True if the signal matches {@code expected}. */
        public boolean is(Class<?> expected) {
            Objects.requireNonNull(expected, "expected");
            return signalType.equals(expected) || signalName.equals(SpecResolver.resolveName(expected));
        }

        /**
         * The payload, typed by {@code expected}.
         *
         * @throws IllegalArgumentException if the signal is not {@code expected}
         */
        @SuppressWarnings("unchecked")
        public <S> @Nullable S payload(Class<S> expected) {
            if (!is(expected)) {
                throw new IllegalArgumentException(
                    "Expected signal '" + SpecResolver.resolveName(expected) + "' but got '" + signalName + "'");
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
