package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

/** The {@link BatchContext}s that one claimed batch shares, from before its handlers run until after its commit. */
final class TaskContexts<T> implements AutoCloseable {

    private final String topic;
    private final List<ActiveTaskHandle<T>> tasks;
    private final List<Task<T>> view;
    private final Map<BatchContextRegistration<?>, BatchContext> open = new LinkedHashMap<>();
    private boolean complete;

    TaskContexts(String topic, List<ActiveTaskHandle<T>> tasks) {
        this.topic = topic;
        this.tasks = tasks;
        this.view = Collections.unmodifiableList(tasks);
    }

    /** Fails when a registration does; {@link #close} then closes the contexts that did open. */
    void open(List<BatchContextRegistration<?>> registrations) throws Exception {
        Map<Class<?>, Object> bound = new HashMap<>();
        for (BatchContextRegistration<?> registration : registrations) {
            BatchContext context = registration.create(topic, view);
            open.put(registration, context);
            registration.types().forEach(type -> bound.put(type, context));
        }
        Map<Class<?>, Object> contexts = Map.copyOf(bound);
        tasks.forEach(task -> task.contexts = contexts);
        complete = true;
    }

    /** Lets each context override what the handlers decided; the more severe decision wins. */
    void apply(UnaryOperator<Decision> classify) throws Exception {
        if (!complete) {
            return;
        }
        Map<Long, ActiveTaskHandle<T>> byId = new HashMap<>();
        Map<Long, Decision> decisions = new LinkedHashMap<>();
        for (ActiveTaskHandle<T> task : tasks) {
            byId.put(task.id(), task);
            decisions.put(task.id(), Objects.requireNonNull(task.decision));
        }
        for (BatchContext context : open.values()) {
            Map<Long, Decision> overrides = context.apply(view, Collections.unmodifiableMap(decisions));
            if (overrides == null) {
                continue;
            }
            overrides.forEach((id, override) -> {
                ActiveTaskHandle<T> task = byId.get(id);
                if (task == null) {
                    throw new IllegalStateException("BatchContext.apply returned decision for unknown task id " + id);
                }
                Decision merged = Decision.merge(Objects.requireNonNull(task.decision),
                    classify.apply(Objects.requireNonNull(override, "BatchContext.apply returned null Decision")));
                task.decision = merged;
                decisions.put(id, merged);
            });
        }
    }

    List<CommitHook> commitHooks(List<ActiveTaskHandle<T>> succeeded) {
        List<CommitHook> hooks = new ArrayList<>();
        if (!succeeded.isEmpty()) {
            for (BatchContext context : open.values()) {
                CommitHook hook = context.onCommit(Collections.unmodifiableList(succeeded));
                if (hook != null) {
                    hooks.add(hook);
                }
            }
        }
        return hooks;
    }

    void afterCommit(List<ActiveTaskHandle<T>> succeeded) {
        if (!succeeded.isEmpty()) {
            each("afterCommit", context -> context.afterCommit(Collections.unmodifiableList(succeeded)));
        }
    }

    @Override
    public void close() {
        each("close", BatchContext::close);
    }

    private interface Step {
        void run(BatchContext context) throws Exception;
    }

    /** Runs a step on every context, the last one first when closing; only a fatal error gets out. */
    private void each(String name, Step step) {
        List<Map.Entry<BatchContextRegistration<?>, BatchContext>> contexts = new ArrayList<>(open.entrySet());
        if (name.equals("close")) {
            Collections.reverse(contexts);
        }
        Error fatal = null;
        for (Map.Entry<BatchContextRegistration<?>, BatchContext> entry : contexts) {
            try {
                step.run(entry.getValue());
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    fatal = (Error) t;
                } else {
                    VardeEngine.log.warn("BatchContext '{}' {}() failed on topic {}: {}",
                        entry.getKey().name(), name, topic, t.getMessage(), t);
                }
            }
        }
        if (fatal != null) {
            throw fatal;
        }
    }
}
