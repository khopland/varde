package io.github.khopland.varde.steps;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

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
        EachStep<T> delegate = step instanceof BoundEachStep<T> bound ? bound.delegate : step;
        return new BoundEachStep<>(Objects.requireNonNull(delegate, "step"), contract);
    }

    static <T> BatchStep<T> wrapBatch(BatchStep<T> step, StepContract contract) {
        BatchStep<T> delegate = step instanceof BoundBatchStep<T> bound ? bound.delegate : step;
        return new BoundBatchStep<>(Objects.requireNonNull(delegate, "step"), contract);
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

        BoundEachStep(EachStep<T> delegate, StepContract contract) {
            this.delegate = delegate;
            this.contract = contract;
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

        BoundBatchStep(BatchStep<T> delegate, StepContract contract) {
            this.delegate = delegate;
            this.contract = contract;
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
