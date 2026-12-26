package io.github.khopland.varde.workflow;

import io.github.khopland.varde.TaskDraft;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.jspecify.annotations.Nullable;

/** A run at one of its steps, as the code of the step sees it. */
final class Visit<I> implements Workflow.Run<I> {

    final Activation<I, ?> activation;
    final String path;
    /** Where the step puts values; the scope that the run has at this step gets them when the step is recorded. */
    final Scope scope;
    final Map<Workflow.Key<?>, Object> registered = new LinkedHashMap<>();
    final List<TaskDraft<?>> pushes = new ArrayList<>();
    /** Completes with the runs to execute the step for, or with none when another run has done that. */
    final CompletableFuture<List<Visit<I>>> turn = new CompletableFuture<>();
    private final boolean pure;
    @Nullable Object result;
    @Nullable Throwable failure;
    int durationMs;
    boolean executed;
    boolean recorded;

    /** {@code pure} code may run again, so what it publishes need not be saved at once. */
    Visit(Activation<I, ?> activation, String path, Scope scope, boolean pure) {
        this.activation = activation;
        this.path = path;
        this.scope = new Scope(scope);
        this.pure = pure;
    }

    static Visit<?> of(Workflow.Run<?> run) {
        return (Visit<?>) run;
    }

    /** Whether the run has no more use for the step, because it ends or another branch has won a race. */
    boolean isStopped() {
        return activation.isHalted() || scope.isStopped();
    }

    void register(Workflow.Key<?> key, Object value) {
        scope.put(key.slot(), value);
        synchronized (registered) {
            registered.put(key, value);
        }
    }

    void publish(Class<?> type, @Nullable Object value) {
        activation.publish(type, value, pure);
    }

    void push(@Nullable TaskDraft<?> draft) {
        if (draft != null) {
            pushes.add(draft);
        }
    }

    @Override
    public UUID id() {
        return activation.row.id;
    }

    @Override
    public String workflowName() {
        return activation.row.workflow;
    }

    @Override
    public String businessKey() {
        return activation.row.key;
    }

    @Override
    public int generation() {
        return activation.row.generation;
    }

    @Override
    public int workflowVersion() {
        return activation.row.version;
    }

    @Override
    public I input() {
        return activation.input();
    }

    @Override
    public Map<String, String> headers() {
        return activation.row.headers;
    }

    @Override
    public String idempotencyKey() {
        return workflowName() + "/" + activation.pathInRun(path);
    }

    @Override
    public Instant now() {
        return activation.now();
    }

    @Override
    public UUID uuid() {
        return UUID.nameUUIDFromBytes(idempotencyKey().getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public boolean isCancelRequested() {
        return activation.row.cancelRequested;
    }

    @Override
    public Optional<String> cancelReason() {
        return Optional.ofNullable(activation.row.cancelReason);
    }
}
