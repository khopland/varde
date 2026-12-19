package io.github.khopland.varde.workflow;

import java.util.Optional;

import io.github.khopland.varde.TopicScope;

import org.jspecify.annotations.Nullable;

/** Scoped values bound while a workflow step executes. */
final class WorkflowScope {

    static final ScopedValue<String> IDEMPOTENCY_KEY = ScopedValue.newInstance();
    static final ScopedValue<Boolean> IN_WORKFLOW = ScopedValue.newInstance();

    private static final String NO_STAGING = "in workflow code: "
        + "write on the connection of a transact(...) / transactBatch(...) step, which commits exactly once";

    private WorkflowScope() {}

    static <R extends @Nullable Object, X extends Throwable> R callInStep(
        String idempotencyKey,
        ScopedValue.CallableOp<R, X> op
    ) throws X {
        return ScopedValue.where(IN_WORKFLOW, Boolean.TRUE)
            .where(IDEMPOTENCY_KEY, idempotencyKey)
            .call(() -> TopicScope.callWithoutStaging(NO_STAGING, op));
    }

    static <R extends @Nullable Object, X extends Throwable> R callInWorkflow(
        ScopedValue.CallableOp<R, X> op
    ) throws X {
        return ScopedValue.where(IN_WORKFLOW, Boolean.TRUE)
            .call(() -> TopicScope.callWithoutStaging(NO_STAGING, op));
    }

    static Optional<String> currentIdempotencyKey() {
        return IDEMPOTENCY_KEY.isBound() ? Optional.of(IDEMPOTENCY_KEY.get()) : Optional.empty();
    }

    static boolean isInWorkflow() {
        return IN_WORKFLOW.isBound();
    }
}
