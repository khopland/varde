package io.github.khopland.varde.workflow;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.ExtensionStore;
import io.github.khopland.varde.extension.TaskLog;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.MDC;

/** Handles the messages to the runs of a workflow. The queue gives a run one message at a time. */
record WorkflowDriver<I, O>(WorkflowDefinition<I, O> definition, Supplier<Engine> running) implements BatchHandler<byte[]> {

    @Override
    public Map<Long, Decision> handle(List<Task<byte[]>> tasks) throws InterruptedException {
        Engine engine = running.get();
        engine.pruneIfDue();
        Map<Long, Decision> decisions = new ConcurrentHashMap<>();
        Map<UUID, Task<byte[]>> messages = new LinkedHashMap<>();
        for (Task<byte[]> task : tasks) {
            decisions.put(task.id(), Decision.success()); // unless there is a run that decides otherwise
            try {
                messages.put(UUID.fromString(task.identifier()), task);
            } catch (IllegalArgumentException e) {
                decisions.put(task.id(), Decision.deadLetter(e));
            }
        }
        List<RunRow> runs = engine.store.load(definition.name(), List.copyOf(messages.keySet()));
        Batch<I> batch = new Batch<>(runs.size(), definition.options().stepConcurrency());
        List<Runnable> activations = new ArrayList<>();
        for (RunRow run : runs) {
            Task<byte[]> task = messages.get(run.id);
            if (task != null) {
                run.claim = task.findContext(ExtensionStore.Claim.class).orElse(null);
                activations.add(() -> decisions.put(task.id(), activate(engine, batch, run, task)));
            }
        }
        batch.execute("varde-workflow-" + definition.name(), activations);
        return decisions;
    }

    private Decision activate(Engine engine, Batch<I> batch, RunRow run, Task<byte[]> task) {
        Consumer<Runnable> context = code -> {
            try (VardeObserver.Scope _ = task.openScope();
                 MDC.MDCCloseable _ = MDC.putCloseable("varde.workflow", definition.name())) {
                // Its steps have threads of their own, where no task is bound
                TopicScope.callWithLog(task.findContext(TaskLog.class).orElse(null), () -> engine.withHeaders(run.headers, () -> {
                    engine.store.runFor(task, code);
                    return true;
                }));
            }
        };
        List<Decision> decision = new ArrayList<>();
        try {
            context.accept(() -> decision.add(new Activation<>(definition, run, engine, batch, context)
                .run(task.id(), () -> Journal.decode(Objects.requireNonNullElse(task.payload(), new byte[0])))));
            return decision.getFirst();
        } catch (Throwable t) {
            return Decision.retry(t);
        }
    }
}
