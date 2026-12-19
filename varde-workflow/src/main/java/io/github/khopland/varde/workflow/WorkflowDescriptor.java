package io.github.khopland.varde.workflow;

import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TypeRef;

/** Resolved persisted workflow name and generic input/output types for a {@link WorkflowSpec}. */
record WorkflowDescriptor<I, O>(String name, TypeRef<I> inputType, TypeRef<O> outputType) {

    private static final Set<Class<?>> WORKFLOW_SPI_BASES = Set.of(
        WorkflowSpec.class,
        WorkflowHandler.class,
        VoidWorkflowHandler.class
    );

    private static final ClassValue<WorkflowDescriptor<?, ?>> CACHE = new ClassValue<>() {
        @Override
        protected WorkflowDescriptor<?, ?> computeValue(Class<?> type) {
            return compute(type);
        }
    };

    WorkflowDescriptor {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(inputType, "inputType");
        Objects.requireNonNull(outputType, "outputType");
    }

    @SuppressWarnings("unchecked")
    static <I, O> WorkflowDescriptor<I, O> resolve(Class<? extends WorkflowSpec<I, O>> specClass) {
        Objects.requireNonNull(specClass, "specClass");
        return (WorkflowDescriptor<I, O>) CACHE.get(specClass);
    }

    @SuppressWarnings("unchecked")
    static <O> WorkflowDescriptor<?, O> resolveOutput(Class<? extends WorkflowSpec<?, O>> specClass) {
        Objects.requireNonNull(specClass, "specClass");
        return (WorkflowDescriptor<?, O>) CACHE.get(specClass);
    }

    static WorkflowDescriptor<?, ?> resolveRaw(Class<?> specClass) {
        Objects.requireNonNull(specClass, "specClass");
        if (!WorkflowSpec.class.isAssignableFrom(specClass)) {
            throw new IllegalArgumentException(specClass.getName() + " does not implement WorkflowSpec");
        }
        return CACHE.get(specClass);
    }

    static String resolveName(Class<? extends WorkflowSpec<?, ?>> specClass) {
        return resolveRaw(specClass).name();
    }

    private static WorkflowDescriptor<?, ?> compute(Class<?> specClass) {
        Class<?> unwrapped = SpecResolver.unwrapProxy(specClass);
        if (WORKFLOW_SPI_BASES.contains(unwrapped)) {
            throw new IllegalArgumentException(
                "Cannot use SPI base interface " + unwrapped.getSimpleName() + " directly as a workflow spec");
        }
        String name = SpecResolver.resolveName(unwrapped, WorkflowSpec.class, WORKFLOW_SPI_BASES);
        TypeRef<?> inputType = SpecResolver.resolveTypeRef(unwrapped, WorkflowSpec.class, 0);
        TypeRef<?> outputType = SpecResolver.resolveTypeRef(unwrapped, WorkflowSpec.class, 1);
        return new WorkflowDescriptor<>(name, inputType, outputType);
    }
}
