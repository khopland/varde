package io.github.khopland.varde.workflow;

import io.github.khopland.varde.extension.SpecResolver;
import java.time.Instant;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** What ended an {@code awaitAny} step. */
@Experimental
public sealed interface WaitResult {

    record Signalled(String signalName, @Nullable Object payload) implements WaitResult {

        public boolean is(Class<?> signalType) {
            return signalName.equals(SpecResolver.resolveName(signalType));
        }

        public <S> @Nullable S payload(Class<S> signalType) {
            if (!is(signalType)) {
                throw new IllegalStateException("Signal is '" + signalName + "', not " + signalType.getName());
            }
            return signalType.cast(payload);
        }
    }

    record TimedOut(Instant deadline) implements WaitResult {}
}
