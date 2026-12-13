package io.github.khopland.varde.flow;

import java.util.Objects;

import io.github.khopland.varde.TypeRef;

/**
 * Typed reference to a workflow, shared between the code that starts runs and the code that registers the workflow.
 * Mirrors {@link io.github.khopland.varde.TopicRef}.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public record WorkflowRef<I, O>(String name, TypeRef<I> inputType, TypeRef<O> outputType) {

    public WorkflowRef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(inputType, "inputType");
        Objects.requireNonNull(outputType, "outputType");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Workflow name must not be blank");
        }
    }

    public static <I, O> WorkflowRef<I, O> of(String name, Class<I> input, Class<O> output) {
        return new WorkflowRef<>(name, TypeRef.of(input), TypeRef.of(output));
    }

    public static <I, O> WorkflowRef<I, O> of(String name, TypeRef<I> input, TypeRef<O> output) {
        return new WorkflowRef<>(name, input, output);
    }

    public static <I> WorkflowRef<I, Void> ofVoid(String name, Class<I> input) {
        return new WorkflowRef<>(name, TypeRef.of(input), TypeRef.of(Void.class));
    }
}
