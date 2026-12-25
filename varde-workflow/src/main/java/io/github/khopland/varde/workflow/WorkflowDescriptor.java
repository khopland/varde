package io.github.khopland.varde.workflow;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TypeRef;
import java.util.Set;

/** The name and types that a {@link WorkflowSpec} declares. */
record WorkflowDescriptor<I, O>(String name, TypeRef<I> inputType, TypeRef<O> outputType) {

    private static final Set<Class<?>> BASES = Set.of(WorkflowSpec.class, WorkflowHandler.class, VoidWorkflowHandler.class,
        FlowHandler.class);

    private static final ClassValue<WorkflowDescriptor<?, ?>> CACHE = new ClassValue<>() {
        @Override
        protected WorkflowDescriptor<?, ?> computeValue(Class<?> type) {
            Class<?> spec = SpecResolver.unwrapProxy(type);
            Checks.that(WorkflowSpec.class.isAssignableFrom(spec) && !BASES.contains(spec),
                spec.getName() + " is not an interface or class of yours that extends WorkflowSpec");
            return new WorkflowDescriptor<>(SpecResolver.resolveName(spec, WorkflowSpec.class, BASES),
                SpecResolver.resolveTypeRef(spec, WorkflowSpec.class, 0), SpecResolver.resolveTypeRef(spec, WorkflowSpec.class, 1));
        }
    };

    @SuppressWarnings("unchecked")
    static <I, O> WorkflowDescriptor<I, O> resolve(Class<? extends WorkflowSpec<I, O>> spec) {
        return (WorkflowDescriptor<I, O>) CACHE.get(spec);
    }

    static String nameOf(Class<? extends WorkflowSpec<?, ?>> spec) {
        return CACHE.get(spec).name();
    }

    @SuppressWarnings("unchecked")
    static <O> TypeRef<O> outputOf(Class<? extends WorkflowSpec<?, O>> spec) {
        return (TypeRef<O>) CACHE.get(spec).outputType();
    }

    /** A handler may be an implementation of a spec, or carry one that its class does not say. */
    @SuppressWarnings("unchecked")
    static <I, O> WorkflowDescriptor<I, O> of(WorkflowHandler<I, O> handler) {
        if (handler instanceof Workflow<I, O> workflow && workflow.descriptor() != null) {
            return workflow.descriptor();
        }
        Class<?> spec = handler.workflowSpec();
        return (WorkflowDescriptor<I, O>) CACHE.get(spec != null ? spec : handler.getClass());
    }
}
