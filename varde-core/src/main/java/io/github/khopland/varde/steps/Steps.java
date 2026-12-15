package io.github.khopland.varde.steps;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * Typed factories for building contract-carrying {@link EachStep} and {@link BatchStep} instances.
 *
 * <p>Steps constructed here carry their {@link SupplementKey} contracts automatically, so
 * {@link Pipeline.Builder#build()} validates ordering, missing providers, duplicate writes, and
 * parallel races before any task runs — including across reusable Spring {@code @Component} steps
 * and shared {@link Pipeline.Fragment}s.
 */
public final class Steps {

    private Steps() {}

    // -- imperative helpers ---------------------------------------------------------------------

    /** Identity helper for attaching {@code .requires(...)} / {@code .provides(...)} to a lambda. */
    public static <T> EachStep<T> each(EachStep<T> step) {
        return Objects.requireNonNull(step, "step");
    }

    /** Identity helper for attaching {@code .requires(...)} / {@code .provides(...)} to a lambda. */
    public static <T> BatchStep<T> batch(BatchStep<T> step) {
        return Objects.requireNonNull(step, "step");
    }

    /** A batch step that lets every task continue (no need to {@code return Map.of()}). */
    public static <T> BatchStep<T> batchAction(BatchAction<T> action) {
        Objects.requireNonNull(action, "action");
        return (tasks, supplement) -> {
            action.apply(tasks, supplement);
            return Map.of();
        };
    }

    // -- conditional steps ----------------------------------------------------------------------

    /**
     * Runs {@code step} with only the batch's tasks that match {@code condition}; the others go on untouched. The step
     * is not called when no task matches.
     *
     * <p>An exception from {@code step} (other than {@link SupplementException}) retries only the matching tasks,
     * and so does a decision for a task the step was not given. A {@code condition} that throws retries every task,
     * like any other failing step.
     *
     * <p>The wrapped step keeps its {@linkplain BatchStep#requiredKeys() required} and
     * {@linkplain BatchStep#cachedKeys() cached} keys. It must not {@linkplain BatchStep#providedKeys() provide}
     * keys, since tasks that do not match (or a batch where none match) would reach later steps without the value.
     * Use {@link BatchStep#caches} for a value later steps read with
     * {@link BatchSupplement#computeIfAbsent}, or provide a {@code TaskKey<Optional<V>>} for every task in an
     * unconditional step.
     *
     * @throws IllegalArgumentException if {@code step} declares provided keys
     */
    public static <T> BatchStep<T> when(TaskCondition<T> condition, BatchStep<T> step) {
        Objects.requireNonNull(condition, "condition");
        Objects.requireNonNull(step, "step");
        if (!step.providedKeys().isEmpty()) {
            throw new IllegalArgumentException(
                "Steps.when cannot wrap a step that provides " + step.providedKeys()
                    + ": tasks that do not match would not get the value");
        }
        BatchStep<T> conditional = (tasks, supplement) -> {
            List<Task<T>> matching = new ArrayList<>(tasks.size());
            for (Task<T> task : tasks) {
                if (condition.test(task)) {
                    matching.add(task);
                }
            }
            if (matching.isEmpty()) {
                return Map.of();
            }
            List<Task<T>> given = Collections.unmodifiableList(matching);
            try {
                Map<Long, Decision> returned = step.apply(given, supplement);
                if (returned == null) {
                    throw new IllegalStateException("Batch step returned null instead of a map of decisions");
                }
                Set<Long> ids = new LinkedHashSet<>(given.size() * 2);
                for (Task<T> task : given) {
                    ids.add(task.id());
                }
                for (Map.Entry<Long, Decision> entry : returned.entrySet()) {
                    if (!ids.contains(entry.getKey())) {
                        throw new IllegalStateException(
                            "Batch step decided task " + entry.getKey() + " that it was not given");
                    }
                    if (entry.getValue() == null) {
                        throw new IllegalStateException("Batch step returned no decision for task " + entry.getKey());
                    }
                }
                return returned;
            } catch (SupplementException e) {
                throw e;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                Map<Long, Decision> retries = new LinkedHashMap<>();
                for (Task<T> task : given) {
                    retries.put(task.id(), Decision.retry(e));
                }
                return retries;
            }
        };
        StepContract contract = new StepContract(step.requiredKeys(), Set.of(), step.cachedKeys());
        return StepContract.wrapBatch(conditional, contract);
    }

    // -- batch filters --------------------------------------------------------------------------

    /** Which task to keep when a batch contains multiple tasks with the same {@link Task#identifier()}. */
    public enum Keep {
        /** Keep the task with the highest {@link Task#id()} (most recently pushed). */
        NEWEST,
        /** Keep the task with the lowest {@link Task#id()} (earliest pushed). */
        OLDEST
    }

    /**
     * Deduplicates repeated {@link Task#identifier()} values within the active batch, keeping either
     * the {@link Keep#NEWEST} or {@link Keep#OLDEST} task per identifier and stopping every other
     * duplicate with {@link Decision#filtered(String) Decision.filtered("duplicate identifier")}.
     *
     * <p>Tasks keep their batch order.
     */
    public static <T> BatchStep<T> deduplicateByIdentifier(Keep keep) {
        return deduplicateByIdentifier(keep, Decision.filtered("duplicate identifier"));
    }

    /**
     * Deduplicates repeated {@link Task#identifier()} values within the active batch, keeping either
     * the {@link Keep#NEWEST} or {@link Keep#OLDEST} task per identifier and stopping every other
     * duplicate with {@code onDuplicate}, typically {@link Decision#filtered(String)}.
     *
     * <p>Tasks keep their batch order.
     */
    public static <T> BatchStep<T> deduplicateByIdentifier(Keep keep, Decision onDuplicate) {
        Objects.requireNonNull(onDuplicate, "onDuplicate");
        return deduplicateByIdentifier(keep, (_, _) -> onDuplicate);
    }

    /**
     * Deduplicates repeated {@link Task#identifier()} values within the active batch, keeping either
     * the {@link Keep#NEWEST} or {@link Keep#OLDEST} task per identifier and stopping every other
     * duplicate with the decision {@code onDuplicate} computes from the duplicate task and the
     * task that was kept.
     *
     * <p>Tasks keep their batch order.
     */
    public static <T> BatchStep<T> deduplicateByIdentifier(Keep keep, DuplicateFn<T> onDuplicate) {
        Objects.requireNonNull(keep, "keep");
        Objects.requireNonNull(onDuplicate, "onDuplicate");
        return (tasks, _) -> {
            Map<String, Task<T>> kept = new LinkedHashMap<>();
            for (Task<T> task : tasks) {
                kept.merge(task.identifier(), task, (a, b) -> switch (keep) {
                    case NEWEST -> a.id() >= b.id() ? a : b;
                    case OLDEST -> a.id() <= b.id() ? a : b;
                });
            }
            if (kept.size() == tasks.size()) {
                return Map.of();
            }
            Map<Long, Decision> decisions = new LinkedHashMap<>();
            for (Task<T> task : tasks) {
                Task<T> winner = kept.get(task.identifier());
                if (winner != null && winner.id() != task.id()) {
                    decisions.put(task.id(), Objects.requireNonNull(
                        onDuplicate.apply(task, winner), "onDuplicate returned null decision"));
                }
            }
            return decisions;
        };
    }

    /**
     * Keeps only the newest task (highest {@link Task#id()}) for each {@link Task#identifier()} in the batch and
     * stops every older duplicate with {@code onDuplicate}, typically {@link Decision#filtered(String)}.
     *
     * <p>Equivalent to {@link #deduplicateByIdentifier(Keep, Decision) deduplicateByIdentifier(Keep.NEWEST, onDuplicate)}.
     */
    public static <T> BatchStep<T> latestPerIdentifier(Decision onDuplicate) {
        return deduplicateByIdentifier(Keep.NEWEST, onDuplicate);
    }

    /**
     * Keeps only the newest task (highest {@link Task#id()}) for each {@link Task#identifier()} in the batch and
     * stops every older duplicate with the decision {@code onDuplicate} computes from the older task and the
     * task that supersedes it.
     *
     * <p>Equivalent to {@link #deduplicateByIdentifier(Keep, DuplicateFn) deduplicateByIdentifier(Keep.NEWEST, onDuplicate)}.
     */
    public static <T> BatchStep<T> latestPerIdentifier(DuplicateFn<T> onDuplicate) {
        return deduplicateByIdentifier(Keep.NEWEST, onDuplicate);
    }

    // -- batch providers (total: missing tasks stop with onMissing) -----------------------------

    /** Provides a single batch-wide {@link BatchKey} value for the active batch. */
    public static <T, V> BatchStep<T> provideBatch(BatchKey<V> key, BatchValueFn<T, V> provider) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(provider, "provider");
        BatchStep<T> step = (tasks, supplement) -> {
            V value = provider.apply(tasks);
            if (value == null) {
                throw new SupplementException("Provider for " + key + " returned null");
            }
            supplement.put(key, value);
            return Map.of();
        };
        return step.provides(key);
    }

    /**
     * Provides a per-task {@link TaskKey} value from a bulk lookup keyed by {@link Task#id()}.
     * Any active task missing from the returned map (or mapped to {@code null}) is stopped with
     * {@code onMissing}, guaranteeing every surviving task has a non-null value downstream.
     */
    public static <T, V> BatchStep<T> provideBatch(
        TaskKey<V> key,
        BatchMapFn<T, V> provider,
        Decision onMissing
    ) {
        Objects.requireNonNull(onMissing, "onMissing");
        return provideBatch(key, provider, _ -> onMissing);
    }

    /**
     * Provides a per-task {@link TaskKey} value from a bulk lookup keyed by {@link Task#id()},
     * stopping any missing task with the decision computed by {@code onMissing}.
     */
    public static <T, V> BatchStep<T> provideBatch(
        TaskKey<V> key,
        BatchMapFn<T, V> provider,
        Function<Task<T>, Decision> onMissing
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(onMissing, "onMissing");
        BatchStep<T> step = (tasks, supplement) -> {
            Map<Long, V> fetched = provider.apply(tasks);
            if (fetched == null) {
                throw new SupplementException("Provider for " + key + " returned null map");
            }
            Map<Long, Decision> decisions = new LinkedHashMap<>();
            for (Task<T> task : tasks) {
                V value = fetched.get(task.id());
                if (value != null) {
                    supplement.put(key, task, value);
                } else {
                    Decision decision = Objects.requireNonNull(
                        onMissing.apply(task), "onMissing returned null decision");
                    decisions.put(task.id(), decision);
                }
            }
            return decisions;
        };
        return step.provides(key);
    }

    /**
     * Bulk-fetches a {@link TaskKey} value by joining tasks through an extracted lookup key (such
     * as a customer ID). Distinct non-null join keys are fetched once; any task whose join key is
     * {@code null} or absent from the fetched map is stopped with {@code onMissing}.
     */
    public static <T, K, V> BatchStep<T> provideBatchBy(
        TaskKey<V> key,
        Function<Task<T>, @Nullable K> keyExtractor,
        BatchJoinFn<K, V> fetcher,
        Decision onMissing
    ) {
        Objects.requireNonNull(onMissing, "onMissing");
        return provideBatchBy(key, keyExtractor, fetcher, _ -> onMissing);
    }

    /**
     * Bulk-fetches a {@link TaskKey} value by joining tasks through an extracted lookup key,
     * stopping any missing task with the decision computed by {@code onMissing}.
     */
    public static <T, K, V> BatchStep<T> provideBatchBy(
        TaskKey<V> key,
        Function<Task<T>, @Nullable K> keyExtractor,
        BatchJoinFn<K, V> fetcher,
        Function<Task<T>, Decision> onMissing
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(keyExtractor, "keyExtractor");
        Objects.requireNonNull(fetcher, "fetcher");
        Objects.requireNonNull(onMissing, "onMissing");
        BatchStep<T> step = (tasks, supplement) -> {
            List<@Nullable K> taskKeys = new ArrayList<>(tasks.size());
            Set<K> distinctKeys = new LinkedHashSet<>();
            for (Task<T> task : tasks) {
                K joinKey = keyExtractor.apply(task);
                taskKeys.add(joinKey);
                if (joinKey != null) {
                    distinctKeys.add(joinKey);
                }
            }
            Map<K, V> fetched = distinctKeys.isEmpty()
                ? Map.of()
                : fetcher.apply(List.copyOf(distinctKeys));
            if (fetched == null) {
                throw new SupplementException("Fetcher for " + key + " returned null map");
            }
            Map<Long, Decision> decisions = new LinkedHashMap<>();
            for (int i = 0; i < tasks.size(); i++) {
                Task<T> task = tasks.get(i);
                K joinKey = taskKeys.get(i);
                V value = joinKey == null ? null : fetched.get(joinKey);
                if (value != null) {
                    supplement.put(key, task, value);
                } else {
                    Decision decision = Objects.requireNonNull(
                        onMissing.apply(task), "onMissing returned null decision");
                    decisions.put(task.id(), decision);
                }
            }
            return decisions;
        };
        return step.provides(key);
    }

    // -- per-task providers (0..3 required keys) ------------------------------------------------

    public static <T, V> EachStep<T> provideEach(TaskKey<V> key, ValueFn0<T, V> fn) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> {
            V value = fn.apply(task);
            if (value == null) {
                throw new SupplementException("Provider for " + key + " returned null for task " + task.id());
            }
            s.put(key, value);
            return Decision.success();
        };
        return step.provides(key);
    }

    public static <T, A, V> EachStep<T> provideEach(
        TaskKey<V> key,
        SupplementKey<A> req1,
        ValueFn1<T, A, V> fn
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> {
            V value = fn.apply(task, resolve(req1, s));
            if (value == null) {
                throw new SupplementException("Provider for " + key + " returned null for task " + task.id());
            }
            s.put(key, value);
            return Decision.success();
        };
        return step.requires(req1).provides(key);
    }

    public static <T, A, B, V> EachStep<T> provideEach(
        TaskKey<V> key,
        SupplementKey<A> req1,
        SupplementKey<B> req2,
        ValueFn2<T, A, B, V> fn
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(req2, "req2");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> {
            V value = fn.apply(task, resolve(req1, s), resolve(req2, s));
            if (value == null) {
                throw new SupplementException("Provider for " + key + " returned null for task " + task.id());
            }
            s.put(key, value);
            return Decision.success();
        };
        return step.requires(req1, req2).provides(key);
    }

    public static <T, A, B, C, V> EachStep<T> provideEach(
        TaskKey<V> key,
        SupplementKey<A> req1,
        SupplementKey<B> req2,
        SupplementKey<C> req3,
        ValueFn3<T, A, B, C, V> fn
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(req2, "req2");
        Objects.requireNonNull(req3, "req3");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> {
            V value = fn.apply(task, resolve(req1, s), resolve(req2, s), resolve(req3, s));
            if (value == null) {
                throw new SupplementException("Provider for " + key + " returned null for task " + task.id());
            }
            s.put(key, value);
            return Decision.success();
        };
        return step.requires(req1, req2, req3).provides(key);
    }

    // -- per-task consumers (1..4 required keys, any mix of TaskKey and BatchKey) ---------------

    public static <T, A> EachStep<T> requireEach(SupplementKey<A> req1, EachFn1<T, A> fn) {
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> fn.apply(task, resolve(req1, s));
        return step.requires(req1);
    }

    public static <T, A, B> EachStep<T> requireEach(
        SupplementKey<A> req1,
        SupplementKey<B> req2,
        EachFn2<T, A, B> fn
    ) {
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(req2, "req2");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> fn.apply(task, resolve(req1, s), resolve(req2, s));
        return step.requires(req1, req2);
    }

    public static <T, A, B, C> EachStep<T> requireEach(
        SupplementKey<A> req1,
        SupplementKey<B> req2,
        SupplementKey<C> req3,
        EachFn3<T, A, B, C> fn
    ) {
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(req2, "req2");
        Objects.requireNonNull(req3, "req3");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> fn.apply(task, resolve(req1, s), resolve(req2, s), resolve(req3, s));
        return step.requires(req1, req2, req3);
    }

    public static <T, A, B, C, D> EachStep<T> requireEach(
        SupplementKey<A> req1,
        SupplementKey<B> req2,
        SupplementKey<C> req3,
        SupplementKey<D> req4,
        EachFn4<T, A, B, C, D> fn
    ) {
        Objects.requireNonNull(req1, "req1");
        Objects.requireNonNull(req2, "req2");
        Objects.requireNonNull(req3, "req3");
        Objects.requireNonNull(req4, "req4");
        Objects.requireNonNull(fn, "fn");
        EachStep<T> step = (task, s) -> fn.apply(
            task, resolve(req1, s), resolve(req2, s), resolve(req3, s), resolve(req4, s));
        return step.requires(req1, req2, req3, req4);
    }

    // -- batch consumers ------------------------------------------------------------------------

    /** Bulk step receiving all active tasks alongside their values for {@code key}. */
    public static <T, A> BatchStep<T> requireBatch(TaskKey<A> key, BatchConsumeTaskFn<T, A> fn) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(fn, "fn");
        BatchStep<T> step = (tasks, s) -> {
            Map<Task<T>, A> values = new LinkedHashMap<>(tasks.size());
            for (Task<T> task : tasks) {
                values.put(task, s.get(key, task));
            }
            return fn.apply(tasks, Collections.unmodifiableMap(values));
        };
        return step.requires(key);
    }

    /** Bulk step receiving all active tasks alongside the batch-wide value for {@code key}. */
    public static <T, A> BatchStep<T> requireBatch(BatchKey<A> key, BatchConsumeValueFn<T, A> fn) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(fn, "fn");
        BatchStep<T> step = (tasks, s) -> fn.apply(tasks, s.get(key));
        return step.requires(key);
    }

    private static <V> V resolve(SupplementKey<V> key, TaskSupplement supplement) {
        return switch (key) {
            case TaskKey<V> tk -> supplement.get(tk);
            case BatchKey<V> bk -> supplement.get(bk);
        };
    }

    // -- functional interfaces ------------------------------------------------------------------

    @FunctionalInterface
    public interface BatchAction<T> {
        void apply(List<Task<T>> tasks, BatchSupplement supplement) throws Exception;
    }

    @FunctionalInterface
    public interface TaskCondition<T> {
        boolean test(Task<T> task) throws Exception;
    }

    @FunctionalInterface
    public interface DuplicateFn<T> {
        Decision apply(Task<T> duplicate, Task<T> latest);
    }

    @FunctionalInterface
    public interface BatchValueFn<T, V> {
        V apply(List<Task<T>> tasks) throws Exception;
    }

    @FunctionalInterface
    public interface BatchMapFn<T, V> {
        Map<Long, V> apply(List<Task<T>> tasks) throws Exception;
    }

    @FunctionalInterface
    public interface BatchJoinFn<K, V> {
        Map<K, V> apply(List<K> keys) throws Exception;
    }

    @FunctionalInterface
    public interface BatchConsumeTaskFn<T, A> {
        Map<Long, Decision> apply(List<Task<T>> tasks, Map<Task<T>, A> values) throws Exception;
    }

    @FunctionalInterface
    public interface BatchConsumeValueFn<T, A> {
        Map<Long, Decision> apply(List<Task<T>> tasks, A value) throws Exception;
    }

    @FunctionalInterface
    public interface ValueFn0<T, V> {
        V apply(Task<T> task) throws Exception;
    }

    @FunctionalInterface
    public interface ValueFn1<T, A, V> {
        V apply(Task<T> task, A a) throws Exception;
    }

    @FunctionalInterface
    public interface ValueFn2<T, A, B, V> {
        V apply(Task<T> task, A a, B b) throws Exception;
    }

    @FunctionalInterface
    public interface ValueFn3<T, A, B, C, V> {
        V apply(Task<T> task, A a, B b, C c) throws Exception;
    }

    @FunctionalInterface
    public interface EachFn1<T, A> {
        Decision apply(Task<T> task, A a) throws Exception;
    }

    @FunctionalInterface
    public interface EachFn2<T, A, B> {
        Decision apply(Task<T> task, A a, B b) throws Exception;
    }

    @FunctionalInterface
    public interface EachFn3<T, A, B, C> {
        Decision apply(Task<T> task, A a, B b, C c) throws Exception;
    }

    @FunctionalInterface
    public interface EachFn4<T, A, B, C, D> {
        Decision apply(Task<T> task, A a, B b, C c, D d) throws Exception;
    }
}
