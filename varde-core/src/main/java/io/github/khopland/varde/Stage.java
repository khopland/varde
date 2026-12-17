package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BiFunction;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * A point in a {@link PipelineHandler}'s pipeline where each task carries a value of type {@code S}.
 * Every step returns a new stage, so the compiler checks that each step gets what the one before it made.
 *
 * <ul>
 *   <li>{@link #check}: stop some tasks, let the rest continue.</li>
 *   <li>{@link #then}: turn the value into the next value.</li>
 *   <li>{@link #fetchAll}: one lookup for the whole batch.</li>
 *   <li>{@link #parallel}: two calls for a task at the same time.</li>
 *   <li>{@link #batch}: one call for the whole batch.</li>
 *   <li>{@link #sendAtEnd}: hand a message to a {@link BatchSender}, sent once the batch is decided.</li>
 *   <li>{@link #finish}: the final decision.</li>
 * </ul>
 *
 * <p>Steps are plain functions, so they can be methods or constants shared between handlers. Keep the
 * stage a step returns: a step whose result is dropped is not part of the pipeline.
 *
 * <p>In the steps that take one task, pushes through {@link Topic} and {@link Varde} are staged on that
 * task as in a {@link TopicHandler}. In {@link #fetchAll}'s lookup and in {@link #batch} no single task is
 * current, so push with {@code item.task().push(...)} there.
 *
 * <p>The first stage's value is {@link Task#payload()}, which is {@code null} for a task pushed without one.
 * No later value may be {@code null}; a step that returns {@code null} retries its task.
 *
 * @param <T> payload type
 * @param <S> type of the value each task carries here
 */
public final class Stage<T, S> {

    /** Decides whether a task continues. */
    @FunctionalInterface
    public interface Check<T, S> {
        Decision check(Task<T> task, S value) throws Exception;
    }

    /** Turns a task's value into its next value. */
    @FunctionalInterface
    public interface Step<T, S, R> {
        R apply(Task<T> task, S value) throws Exception;
    }

    /** Loads the values for a batch's distinct keys; a key without a value is left out of the map. */
    @FunctionalInterface
    public interface Loader<K, V> {
        Map<K, V> load(Set<K> keys) throws Exception;
    }

    /** Combines a value with the results of two parallel calls. */
    @FunctionalInterface
    public interface Combine<S, A, B, R> {
        R apply(S value, A first, B second) throws Exception;
    }

    /** One bulk call for a batch: returns one result per item, in the same order. */
    @FunctionalInterface
    public interface BatchStep<T, S, R> {
        List<R> apply(List<Item<T, S>> items) throws Exception;
    }

    /** Makes the message to send for a task, or {@code null} to send nothing. */
    @FunctionalInterface
    public interface Message<T, S, M> {
        @Nullable M create(Task<T> task, S value) throws Exception;
    }

    /** A task and the value it carries, as given to {@link #batch}. */
    public record Item<T, S>(Task<T> task, S value) {}

    private final List<Pipeline.Node<T>> nodes;
    private final Set<Class<?>> requiredContexts;

    Stage(List<Pipeline.Node<T>> nodes, Set<Class<?>> requiredContexts) {
        this.nodes = nodes;
        this.requiredContexts = requiredContexts;
    }

    private <R> Stage<T, R> add(Pipeline.Node<T> node) {
        return new Stage<>(append(nodes, node), requiredContexts);
    }

    private static <E> List<E> append(List<E> list, E last) {
        List<E> out = new ArrayList<>(list);
        out.add(last);
        return List.copyOf(out);
    }

    /**
     * Continues with the tasks for which {@code check} returns {@link Decision#success()}; any other
     * decision is that task's final one.
     */
    public Stage<T, S> check(Check<T, S> check) {
        Objects.requireNonNull(check, "check");
        return add(run -> run.<S>each((slot, task, value) -> {
            Decision decision = check.check(task, value);
            if (!(decision instanceof Decision.Success)) {
                run.decide(slot, decision);
            }
        }));
    }

    /** Replaces each task's value with the one {@code step} returns. */
    public <R> Stage<T, R> then(Step<T, S, R> step) {
        Objects.requireNonNull(step, "step");
        return add(run -> run.<S>each((slot, task, value) -> run.next(slot, step.apply(task, value))));
    }

    /**
     * Looks up something for every task with one call to {@code loader}, which gets the distinct keys of
     * the active tasks.
     *
     * @param key     the key to look up for a value; {@code null} counts as missing
     * @param loader  loads all keys at once
     * @param combine makes the next value from the current one and what was loaded for its key
     * @param missing the final decision of a task whose key was not loaded
     */
    public <K, V, R> Stage<T, R> fetchAll(
        Function<? super S, ? extends @Nullable K> key,
        Loader<K, V> loader,
        BiFunction<? super S, ? super V, ? extends R> combine,
        Decision missing
    ) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(loader, "loader");
        Objects.requireNonNull(combine, "combine");
        Objects.requireNonNull(missing, "missing");
        return add(run -> {
            Map<Integer, K> keys = new HashMap<>();
            run.<S>each((slot, _, value) -> {
                K k = key.apply(value);
                if (k == null) {
                    run.decide(slot, missing);
                } else {
                    keys.put(slot, k);
                }
            });
            Map<K, V> loaded = new HashMap<>();
            run.bulk(slots -> {
                Set<K> distinct = new LinkedHashSet<>();
                for (int slot : slots) {
                    distinct.add(Objects.requireNonNull(keys.get(slot)));
                }
                Map<K, V> found = loader.load(Collections.unmodifiableSet(distinct));
                if (found == null) {
                    throw new VardeException("fetchAll loader returned null");
                }
                for (K k : distinct) {
                    V v = found.get(k);
                    if (v != null) {
                        loaded.put(k, v);
                    }
                }
            });
            run.<S>each((slot, _, value) -> {
                V v = loaded.get(Objects.requireNonNull(keys.get(slot)));
                if (v == null) {
                    run.decide(slot, missing);
                } else {
                    run.next(slot, combine.apply(value, v));
                }
            });
        });
    }

    /**
     * Makes two calls for a task at the same time, each on its own virtual thread, and combines their
     * results. If one fails the task retries; the step always waits for both calls to end.
     */
    public <A, B, R> Stage<T, R> parallel(Step<T, S, A> first, Step<T, S, B> second, Combine<S, A, B, R> combine) {
        Objects.requireNonNull(first, "first");
        Objects.requireNonNull(second, "second");
        Objects.requireNonNull(combine, "combine");
        return add(run -> run.<S>each((slot, task, value) -> {
            A a;
            B b;
            try (ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<A> one = calls.submit(() -> Pipeline.inScope(task, () -> first.apply(task, value)));
                Future<B> two = calls.submit(() -> Pipeline.inScope(task, () -> second.apply(task, value)));
                try {
                    a = one.get();
                    b = two.get();
                } catch (ExecutionException e) {
                    calls.shutdownNow();
                    throw unwrap(e);
                } catch (InterruptedException e) {
                    calls.shutdownNow();
                    throw e;
                }
            }
            if (a == null || b == null) {
                throw new VardeException("parallel call returned null for task " + task.id());
            }
            run.next(slot, combine.apply(value, a, b));
        }));
    }

    private static Exception unwrap(ExecutionException e) {
        return switch (e.getCause()) {
            case Error error -> throw error;
            case Exception cause -> cause;
            case null, default -> e;
        };
    }

    /**
     * Makes one call for all active tasks. The result has one entry per item, in the same order; a
     * shorter or longer list retries them all. To reject single items, return a value that says so and
     * follow with {@link #check}.
     */
    public <R> Stage<T, R> batch(BatchStep<T, S, R> step) {
        Objects.requireNonNull(step, "step");
        return add(run -> run.bulk(slots -> {
            List<Item<T, S>> items = new ArrayList<>(slots.size());
            for (int slot : slots) {
                items.add(new Item<>(run.task(slot), run.value(slot)));
            }
            List<R> results = step.apply(Collections.unmodifiableList(items));
            if (results == null || results.size() != items.size()) {
                throw new VardeException("batch step returned "
                    + (results == null ? "null" : results.size() + " results") + " for " + items.size() + " tasks");
            }
            // Copied first, so a null fails the whole step rather than leaving it half applied
            List<R> checked = List.copyOf(results);
            for (int i = 0; i < checked.size(); i++) {
                run.next(slots.get(i), checked.get(i));
            }
        }));
    }

    /**
     * Hands a message to the batch's {@code sender} for each task, and carries on with the same value. The
     * sender sends all messages with one call after every task in the batch is decided, leaving out tasks
     * that did not end in {@link Decision.Success}.
     *
     * <p>Register the sender with {@link Varde.Builder#batchContext(BatchContextRegistration)}. See
     * {@link BatchSender} for what happens when sending fails.
     *
     * @param message makes the message; {@code null} sends nothing for that task
     */
    public <M> Stage<T, S> sendAtEnd(Class<? extends BatchSender<M>> sender, Message<T, S, M> message) {
        Objects.requireNonNull(sender, "sender");
        Objects.requireNonNull(message, "message");
        Set<Class<?>> contexts = new LinkedHashSet<>(requiredContexts);
        contexts.add(sender);
        Pipeline.Node<T> node = run -> run.<S>each((_, task, value) -> {
            M m = message.create(task, value);
            if (m != null) {
                task.context(sender).add(task, m);
            }
        });
        return new Stage<>(append(nodes, node), Collections.unmodifiableSet(contexts));
    }

    /**
     * Ends the pipeline with each remaining task's final decision. Register database writes with
     * {@link Task#onCommit} here, so they commit together with the task.
     */
    public Pipeline<T> finish(Check<T, S> finish) {
        Objects.requireNonNull(finish, "finish");
        Pipeline.Node<T> node = run ->
            run.<S>each((slot, task, value) -> run.decide(slot, finish.check(task, value)));
        return new Pipeline<>(append(nodes, node), requiredContexts);
    }
}
