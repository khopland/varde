package io.github.khopland.varde.pipeline;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * Thread-safe backing store for {@link Pipeline.Context}, managing batch-wide and per-task slots
 * and producing diagnostic errors when a value is looked up under the wrong scope.
 */
final class PipelineContextStore {

    /** Where a value is: a task's, or the batch's when {@code task} is null. */
    private record Slot(@Nullable Long task, Class<?> type, @Nullable String name) {
        @Override
        public String toString() {
            return type.getName() + (name != null ? " (key '" + name + "')" : "") + (task != null ? " on task " + task : "");
        }

        String call() {
            return "require(" + (task != null ? "task, " : "") + (name != null ? "key" : type.getSimpleName() + ".class") + ")";
        }
    }

    private final Task<?> sample;
    private final Set<Long> taskIds;
    private final ConcurrentHashMap<Slot, Object> values = new ConcurrentHashMap<>();

    PipelineContextStore(List<? extends Task<?>> tasks) {
        this.sample = tasks.getFirst();
        this.taskIds = tasks.stream().map(Task::id).collect(Collectors.toSet());
    }

    <C> void register(Class<C> type, C value) {
        if (sample.findContext(type).isPresent()) {
            throw new IllegalStateException("Context already bound by ClaimContext for " + type.getName());
        }
        put(new Slot(null, type, null), value);
    }

    <C> void register(Pipeline.Context.Key<C> key, C value) {
        put(new Slot(null, key.type(), key.name()), value);
    }

    <C> void register(Task<?> task, Class<C> type, C value) {
        put(new Slot(task.id(), type, null), value);
    }

    <C> void register(Task<?> task, Pipeline.Context.Key<C> key, C value) {
        put(new Slot(task.id(), key.type(), key.name()), value);
    }

    private void put(Slot slot, Object value) {
        if (slot.task != null && !taskIds.contains(slot.task)) {
            throw new IllegalArgumentException("Task " + slot.task + " does not belong to this batch");
        }
        if (values.putIfAbsent(slot, Objects.requireNonNull(value, "value")) != null) {
            throw new IllegalStateException("Context already registered for " + slot);
        }
    }

    <C> Optional<C> probe(Class<C> type) {
        return get(new Slot(null, type, null), type).or(() -> sample.findContext(type));
    }

    <C> Optional<C> probe(Pipeline.Context.Key<C> key) {
        return get(new Slot(null, key.type(), key.name()), key.type());
    }

    <C> Optional<C> probe(Task<?> task, Class<C> type) {
        return get(new Slot(task.id(), type, null), type);
    }

    <C> Optional<C> probe(Task<?> task, Pipeline.Context.Key<C> key) {
        return get(new Slot(task.id(), key.type(), key.name()), key.type());
    }

    private <C> Optional<C> get(Slot slot, Class<C> type) {
        return Optional.ofNullable(values.get(slot)).map(type::cast);
    }

    <C> C require(Class<C> type) {
        return probe(type).orElseThrow(() -> missing(new Slot(null, type, null)));
    }

    <C> C require(Pipeline.Context.Key<C> key) {
        return probe(key).orElseThrow(() -> missing(new Slot(null, key.type(), key.name())));
    }

    <C> C require(Task<?> task, Class<C> type) {
        return probe(task, type).orElseThrow(() -> missing(new Slot(task.id(), type, null)));
    }

    <C> C require(Task<?> task, Pipeline.Context.Key<C> key) {
        return probe(task, key).orElseThrow(() -> missing(new Slot(task.id(), key.type(), key.name())));
    }

    /** Says so when the value is there, but for the batch instead of the task or the other way round. */
    private IllegalStateException missing(Slot wanted) {
        for (Slot slot : values.keySet()) {
            if (slot.type == wanted.type && Objects.equals(slot.name, wanted.name)
                    && (slot.task == null) != (wanted.task == null)) {
                return new IllegalStateException("No context registered for " + wanted + ", but it is registered "
                    + (slot.task == null ? "batch-wide" : "per-task") + "; use " + slot.call());
            }
        }
        return new IllegalStateException("No context registered for " + wanted + " on topic '" + sample.topic() + "'");
    }
}
