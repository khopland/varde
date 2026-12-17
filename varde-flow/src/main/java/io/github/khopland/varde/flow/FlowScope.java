package io.github.khopland.varde.flow;

import java.util.Optional;

import io.github.khopland.varde.TopicScope;

import org.jspecify.annotations.Nullable;

/** Scoped values bound while a workflow activation or step runs. */
final class FlowScope {

    static final ScopedValue<String> IDEMPOTENCY_KEY = ScopedValue.newInstance();
    static final ScopedValue<Flow> CURRENT_FLOW = ScopedValue.newInstance();

    private static final String NO_STAGING = "in workflow code, which runs again on every activation: "
        + "write on the connection of a flow.transact(...) step, which commits exactly once";

    private FlowScope() {}

    /** Runs workflow code for {@code flow}. It is run again on every activation, so it can't stage on the driver task. */
    static <R, X extends Throwable> R callInFlow(Flow flow, ScopedValue.CallableOp<R, X> op) throws X {
        return ScopedValue.where(CURRENT_FLOW, flow).call(() -> callWithoutStaging(op));
    }

    static <R extends @Nullable Object, X extends Throwable> R callWithoutStaging(ScopedValue.CallableOp<R, X> op) throws X {
        return TopicScope.callWithoutStaging(NO_STAGING, op);
    }

    static Optional<String> currentIdempotencyKey() {
        return IDEMPOTENCY_KEY.isBound() ? Optional.of(IDEMPOTENCY_KEY.get()) : Optional.empty();
    }

    static boolean isInFlow() {
        return CURRENT_FLOW.isBound();
    }
}
