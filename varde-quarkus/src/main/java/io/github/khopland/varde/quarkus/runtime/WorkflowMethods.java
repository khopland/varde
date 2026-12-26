package io.github.khopland.varde.quarkus.runtime;

import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.List;

import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowSpec;

import jakarta.enterprise.invoke.Invoker;
import org.jspecify.annotations.Nullable;

/** The {@link VardeWorkflow} methods of the application. */
public final class WorkflowMethods {
    private static final String DOC = "docs/workflows.md#workflows-as-plain-methods";

    /**
     * A {@link VardeWorkflow} method as the build found it.
     *
     * @param spec the class of the {@code WorkflowSpec}, or empty if it has a name
     */
    public record Found(HandlerMethod method, String name, String spec) {}

    /** Calls the method with the flow as argument number {@code flow}, and the input as the other one if it has two. */
    private record Call(Invoker<Object, @Nullable Object> invoker, int flow, int count) {
        @Nullable Object run(@Nullable Object input, Flow given) throws Exception {
            @Nullable Object[] arguments = new Object[count];
            for (int i = 0; i < count; i++) {
                arguments[i] = i == flow ? given : input;
            }
            return invoker.invoke(null, arguments);
        }
    }

    private final List<WorkflowHandler<?, ?>> handlers;

    private WorkflowMethods(List<WorkflowHandler<?, ?>> handlers) {
        this.handlers = handlers;
    }

    /** Works out all that needs reflection, which in a native image is done while the image is built. */
    public static WorkflowMethods create(List<Found> found) {
        return new WorkflowMethods(found.stream().<WorkflowHandler<?, ?>>map(WorkflowMethods::handler).toList());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static WorkflowHandler<?, ?> handler(Found found) {
        HandlerMethod method = found.method();
        Method reflected = method.reflect();
        int flow = method.parameters().indexOf(Flow.class.getName());
        int count = method.parameters().size();
        Type takes = count < 2 ? Void.class : HandlerMethod.boxed(reflected.getGenericParameterTypes()[1 - flow]);
        Type returns = HandlerMethod.boxed(reflected.getGenericReturnType());
        Workflow.Method<Object, Object> call = new Call(method.newInvoker(), flow, count)::run;
        if (found.spec().isEmpty()) {
            try {
                return Workflow.named(found.name(), (TypeRef<Object>) TypeRef.ofType(takes), (TypeRef<Object>) TypeRef.ofType(returns))
                    .method(call);
            } catch (IllegalArgumentException e) {
                throw method.error("VRD-E305", "has a @VardeWorkflow that can't be used: " + e.getMessage(),
                    "Give the workflow another name.", DOC, e);
            }
        }
        Class<?> spec = method.load(found.spec());
        check(method, "takes", takes, SpecResolver.resolveTypeRef(spec, WorkflowSpec.class, 0), spec, true);
        check(method, "returns", returns, SpecResolver.resolveTypeRef(spec, WorkflowSpec.class, 1), spec, false);
        return Workflow.forSpec((Class) spec).method(call);
    }

    /** A run may leave its input unused, and its method may return nothing only if the spec says so. */
    private static void check(HandlerMethod method, String verb, Type actual, TypeRef<?> declared, Class<?> spec, boolean input) {
        Class<?> has = HandlerMethod.raw(actual);
        Class<?> wants = HandlerMethod.raw(declared.type());
        if (has == null || wants == null || (input && has == Void.class)) {
            return;
        }
        if (input ? !has.isAssignableFrom(wants) : !wants.isAssignableFrom(has)) {
            throw method.error("VRD-E305", verb + " " + has.getSimpleName() + ", but " + spec.getSimpleName() + " " + verb + " "
                + wants.getSimpleName(), "Use the types of " + spec.getSimpleName() + ".", DOC, null);
        }
    }

    void registerOn(VardeWorkflows workflows) {
        handlers.forEach(workflows::register);
    }
}
