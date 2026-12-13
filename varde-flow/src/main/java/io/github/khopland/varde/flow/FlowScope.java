package io.github.khopland.varde.flow;

import java.util.Optional;

/** Scoped values bound while a step runs. */
final class FlowScope {

    static final ScopedValue<String> IDEMPOTENCY_KEY = ScopedValue.newInstance();

    private FlowScope() {}

    static Optional<String> currentIdempotencyKey() {
        return IDEMPOTENCY_KEY.isBound() ? Optional.of(IDEMPOTENCY_KEY.get()) : Optional.empty();
    }
}
