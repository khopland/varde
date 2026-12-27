package io.github.khopland.varde.workflow;

import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.SpecResolver;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A {@link WorkflowHandler} made of a lambda:
 *
 * <pre>{@code
 * Workflow.forSpec(OrderFlow.class)
 *     .configure(options -> options.retention(Duration.ofDays(90)))
 *     .method((order, flow) -> flow.step("charge", () -> payments.charge(order)));
 * }</pre>
 *
 * @param <I> the input of a run
 * @param <O> what a run returns, {@link Void} for nothing
 */
@Experimental
public final class Workflow<I, O> implements WorkflowHandler<I, O> {

    private static final ScopedValue<String> IDEMPOTENCY_KEY = ScopedValue.newInstance();

    /** What a workflow does, see {@link WorkflowHandler#run}. */
    @FunctionalInterface
    public interface Method<I, O> {
        @Nullable O run(I input, Flow flow) throws Exception;
    }

    private final @Nullable Class<? extends WorkflowSpec<I, O>> spec;
    private final @Nullable WorkflowDescriptor<I, O> descriptor;
    private final Consumer<WorkflowOptions.Builder> options;
    private final Method<I, O> method;

    private Workflow(Builder<I, O> builder, Method<I, O> method) {
        this.spec = builder.spec;
        this.descriptor = builder.descriptor;
        this.options = builder.options;
        this.method = Objects.requireNonNull(method, "method");
    }

    /** Begins the workflow of a spec without a handler class of its own. */
    public static <I, O> Builder<I, O> forSpec(Class<? extends WorkflowSpec<I, O>> spec) {
        WorkflowDescriptor.resolve(spec);
        return new Builder<>(spec, null);
    }

    /** Begins a workflow that no class stands for. Start it by its name. */
    public static <I, O> Builder<I, O> named(String name, TypeRef<I> inputType, TypeRef<O> outputType) {
        return new Builder<>(null, new WorkflowDescriptor<>(SpecResolver.requireName(name, "workflow"),
            Objects.requireNonNull(inputType, "inputType"), Objects.requireNonNull(outputType, "outputType")));
    }

    /** Runs a workflow in memory, for unit tests. */
    public static <I, O> WorkflowRunner<I, O> runner(WorkflowHandler<I, O> handler) {
        return new WorkflowRunner<>(handler);
    }

    /** The idempotency key of the step that runs on this thread, if any. */
    public static Optional<String> currentIdempotencyKey() {
        return IDEMPOTENCY_KEY.isBound() ? Optional.of(IDEMPOTENCY_KEY.get()) : Optional.empty();
    }

    static <R extends @Nullable Object> R withIdempotencyKey(String key, ScopedValue.CallableOp<R, Exception> code)
        throws Exception {
        return ScopedValue.where(IDEMPOTENCY_KEY, key).call(code);
    }

    @Override
    public @Nullable O run(I input, Flow flow) throws Exception {
        return method.run(input, flow);
    }

    @Override
    public void configure(WorkflowOptions.Builder builder) {
        options.accept(builder);
    }

    @Override
    public @Nullable Class<? extends WorkflowSpec<I, O>> workflowSpec() {
        return spec;
    }

    @Nullable WorkflowDescriptor<I, O> descriptor() {
        return descriptor;
    }

    /** The options of a workflow, and then what it does. */
    public static final class Builder<I, O> {
        private final @Nullable Class<? extends WorkflowSpec<I, O>> spec;
        private final @Nullable WorkflowDescriptor<I, O> descriptor;
        private Consumer<WorkflowOptions.Builder> options = _ -> {};

        private Builder(@Nullable Class<? extends WorkflowSpec<I, O>> spec, @Nullable WorkflowDescriptor<I, O> descriptor) {
            this.spec = spec;
            this.descriptor = descriptor;
        }

        public Builder<I, O> configure(Consumer<WorkflowOptions.Builder> configurer) {
            options = options.andThen(configurer);
            return this;
        }

        public Workflow<I, O> method(Method<I, O> method) {
            return new Workflow<>(this, method);
        }
    }
}
