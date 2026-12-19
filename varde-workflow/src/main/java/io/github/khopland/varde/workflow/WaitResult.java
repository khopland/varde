package io.github.khopland.varde.workflow;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.varde.SpecResolver;

import org.jspecify.annotations.Nullable;

/** Outcome of an {@code awaitAny} step, stored in {@link Workflow.Context}. */
public sealed interface WaitResult {

    record Signalled(String signalName, @Nullable Object payload) implements WaitResult {
        public Signalled {
            Objects.requireNonNull(signalName, "signalName");
        }

        public boolean is(Class<?> signalType) {
            return signalName.equals(SpecResolver.resolveName(Objects.requireNonNull(signalType, "signalType")));
        }

        public <S> @Nullable S payload(Class<S> signalType) {
            Objects.requireNonNull(signalType, "signalType");
            if (!is(signalType)) {
                throw new IllegalStateException("Signal is '" + signalName + "', not " + signalType.getName());
            }
            return payload == null ? null : signalType.cast(payload);
        }
    }

    record TimedOut(Instant deadline) implements WaitResult {
        public TimedOut {
            Objects.requireNonNull(deadline, "deadline");
        }
    }
}
