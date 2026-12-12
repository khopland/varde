package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/** Package-private immutable key contract and contract-carrying step wrappers. */
record StepContract(
    Set<SupplementKey<?>> required,
    Set<SupplementKey<?>> provided,
    Set<SupplementKey<?>> cached
) {

    static final StepContract EMPTY = new StepContract(Set.of(), Set.of(), Set.of());

    StepContract {
        required = copyOrdered(required);
        provided = copyOrdered(provided);
        cached = copyOrdered(cached);
    }

    StepContract withRequired(SupplementKey<?>... keys) {
        return new StepContract(merge(required, keys), provided, cached);
    }

    StepContract withProvided(SupplementKey<?>... keys) {
        return new StepContract(required, merge(provided, keys), cached);
    }

    StepContract withCached(SupplementKey<?>... keys) {
        return new StepContract(required, provided, merge(cached, keys));
    }

    Set<SupplementKey<?>> readable() {
        Set<SupplementKey<?>> out = new LinkedHashSet<>(required);
        out.addAll(provided);
        out.addAll(cached);
        return Collections.unmodifiableSet(out);
    }

    Set<SupplementKey<?>> cacheable() {
        Set<SupplementKey<?>> out = new LinkedHashSet<>(provided);
        out.addAll(cached);
        return Collections.unmodifiableSet(out);
    }

    static <T> StepContract ofEach(EachStep<T> step) {
        return new StepContract(step.requiredKeys(), step.providedKeys(), step.cachedKeys());
    }

    static <T> StepContract ofBatch(BatchStep<T> step) {
        return new StepContract(step.requiredKeys(), step.providedKeys(), step.cachedKeys());
    }

    static <T> EachStep<T> wrapEach(EachStep<T> step, StepContract contract) {
        return wrapEach(step, contract, step.stepName());
    }

    static <T> EachStep<T> wrapEach(EachStep<T> step, StepContract contract, @Nullable String name) {
        EachStep<T> delegate = step instanceof BoundEachStep<T> bound ? bound.delegate : step;
        return new BoundEachStep<>(Objects.requireNonNull(delegate, "step"), contract, name);
    }

    static <T> BatchStep<T> wrapBatch(BatchStep<T> step, StepContract contract) {
        return wrapBatch(step, contract, step.stepName());
    }

    static <T> BatchStep<T> wrapBatch(BatchStep<T> step, StepContract contract, @Nullable String name) {
        BatchStep<T> delegate = step instanceof BoundBatchStep<T> bound ? bound.delegate : step;
        return new BoundBatchStep<>(Objects.requireNonNull(delegate, "step"), contract, name);
    }

    /** A step's name for {@link PipelineObserver}: its own, or its keys ({@code provides a, requires b}). */
    String describe(@Nullable String name, String fallback) {
        if (name != null) {
            return name;
        }
        List<String> parts = new ArrayList<>(3);
        if (!provided.isEmpty()) {
            parts.add("provides " + keyNames(provided));
        }
        if (!cached.isEmpty()) {
            parts.add("caches " + keyNames(cached));
        }
        if (!required.isEmpty()) {
            parts.add("requires " + keyNames(required));
        }
        return parts.isEmpty() ? fallback : String.join(", ", parts);
    }

    private static String keyNames(Set<SupplementKey<?>> keys) {
        List<String> names = new ArrayList<>(keys.size());
        for (SupplementKey<?> key : keys) {
            names.add(key.name());
        }
        return String.join(" ", names);
    }

    private static Set<SupplementKey<?>> merge(Set<SupplementKey<?>> existing, SupplementKey<?>... added) {
        Objects.requireNonNull(added, "keys");
        Set<SupplementKey<?>> out = new LinkedHashSet<>(existing);
        for (SupplementKey<?> key : added) {
            out.add(Objects.requireNonNull(key, "key"));
        }
        return out;
    }

    private static Set<SupplementKey<?>> copyOrdered(Set<SupplementKey<?>> keys) {
        if (keys.isEmpty()) {
            return Set.of();
        }
        return Collections.unmodifiableSet(new LinkedHashSet<>(keys));
    }

    private static final class BoundEachStep<T> implements EachStep<T> {

        private final EachStep<T> delegate;
        private final StepContract contract;
        private final @Nullable String name;

        BoundEachStep(EachStep<T> delegate, StepContract contract, @Nullable String name) {
            this.delegate = delegate;
            this.contract = contract;
            this.name = name;
        }

        @Override
        public @Nullable String stepName() {
            return name;
        }

        @Override
        public Decision apply(Task<T> task, TaskSupplement supplement) throws Exception {
            return delegate.apply(task, supplement);
        }

        @Override
        public Set<SupplementKey<?>> requiredKeys() {
            return contract.required();
        }

        @Override
        public Set<SupplementKey<?>> providedKeys() {
            return contract.provided();
        }

        @Override
        public Set<SupplementKey<?>> cachedKeys() {
            return contract.cached();
        }
    }

    private static final class BoundBatchStep<T> implements BatchStep<T> {

        private final BatchStep<T> delegate;
        private final StepContract contract;
        private final @Nullable String name;

        BoundBatchStep(BatchStep<T> delegate, StepContract contract, @Nullable String name) {
            this.delegate = delegate;
            this.contract = contract;
            this.name = name;
        }

        @Override
        public @Nullable String stepName() {
            return name;
        }

        @Override
        public Map<Long, Decision> apply(List<Task<T>> tasks, BatchSupplement supplement) throws Exception {
            return delegate.apply(tasks, supplement);
        }

        @Override
        public Set<SupplementKey<?>> requiredKeys() {
            return contract.required();
        }

        @Override
        public Set<SupplementKey<?>> providedKeys() {
            return contract.provided();
        }

        @Override
        public Set<SupplementKey<?>> cachedKeys() {
            return contract.cached();
        }
    }
}
