package io.github.khopland.varde.extension;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * A {@link ClaimContext} that collects messages while a batch runs and sends them with one call at the end.
 *
 * {@snippet :
 * public final class AuditSender extends ClaimSender<AuditEvent> {
 *     private final AuditClient client;
 *
 *     public AuditSender(AuditClient client) { this.client = client; }
 *
 *     @Override
 *     protected void send(List<AuditEvent> events) { client.sendAll(events); }
 * }
 *
 * // One sender per batch
 * builder.claimContext(ClaimContextRegistration.of(AuditSender.class, (topic, tasks) -> new AuditSender(client)));
 *
 * // In any handler; in a pipeline, use Pipeline.Builder.sendAtEnd(AuditSender.class, ...)
 * task.context(AuditSender.class).add(task, new AuditEvent(task.identifier()));
 * }
 *
 * <p>Only messages of tasks that ended in {@link Decision.Success} are sent. {@link #send} runs before those
 * tasks are committed: if it throws, the tasks with messages in it retry, and if the commit fails after it
 * returned, they run and send again. Delivery is therefore at least once, so give the receiver something to
 * deduplicate on, such as {@link Task#idempotencyKey()}.
 *
 * <p>For a message that must be sent exactly when the task commits, push a task instead
 * ({@link Task#push}); for a batched database write, override {@link #onCommit}.
 *
 * @param <M> message type
 */
public abstract class ClaimSender<M> implements ClaimContext {

    private final Map<Long, Queue<M>> staged = new ConcurrentHashMap<>();

    protected ClaimSender() {}

    /** Stages {@code message}, to be sent if {@code task} succeeds. Safe to call from any thread. */
    public final void add(Task<?> task, M message) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(message, "message");
        staged.computeIfAbsent(task.id(), _ -> new ConcurrentLinkedQueue<>()).add(message);
    }

    /**
     * Sends the messages of all successful tasks, in batch order. Called at most once per batch, and not at
     * all when there is nothing to send.
     */
    protected abstract void send(List<M> messages) throws Exception;

    @Override
    public final Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) throws Exception {
        List<M> messages = new ArrayList<>();
        List<Long> senders = new ArrayList<>();
        for (Task<?> task : ClaimContext.succeeded(tasks, decisions)) {
            Queue<M> own = staged.get(task.id());
            if (own != null) {
                messages.addAll(own);
                senders.add(task.id());
            }
        }
        if (messages.isEmpty()) {
            return Map.of();
        }
        try {
            send(Collections.unmodifiableList(messages));
            return Map.of();
        } catch (Exception e) {
            if (e instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
                // Deadline or shutdown: the engine decides the batch
                throw e;
            }
            Decision retry = Decision.retry(e);
            Map<Long, Decision> overrides = new HashMap<>();
            for (Long id : senders) {
                overrides.put(id, retry);
            }
            return overrides;
        }
    }
}
