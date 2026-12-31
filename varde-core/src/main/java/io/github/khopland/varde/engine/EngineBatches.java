package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** {@link Batches} on a connection, in the caller's transaction or on its own. */
final class EngineBatches implements Batches {

    private static final int CANCEL_CHUNK = 1_000;
    private static final int OPEN_OR_GET_ATTEMPTS = 8;
    private static final Sql CANCEL_WAITING = TaskStore.finish("2", "q.batch_id = :batch::bigint", "q.task_id", "");
    private static final Sql REQUEST_CANCEL = Sql.load("task/request_cancel", "target",
        "SELECT q.task_id FROM varde.run_queue q WHERE q.batch_id = :batch::bigint AND q.cancel_requested_at IS NULL "
            + "ORDER BY q.task_id", "wait", "", "returning", "");

    private final VardeEngine engine;
    private final CallerTx caller;

    EngineBatches(VardeEngine engine, CallerTx caller) {
        this.engine = engine;
        this.caller = caller;
    }

    @Override
    public Builder create(String name) {
        validateName(name);
        return new Builder() {
            private @Nullable String key;
            private @Nullable TaskDraft<?> onComplete;

            @Override
            public Builder key(String key) {
                this.key = validateKey(key);
                return this;
            }

            @Override
            public Builder onComplete(TaskDraft<?> draft) {
                this.onComplete = validateOnComplete(draft);
                return this;
            }

            @Override
            public long open() {
                String k = this.key;
                if (k == null) {
                    return caller.run(false, (conn, _) -> createBatch(conn, name, onComplete));
                }
                return caller.run(false, (conn, _) -> createKeyedBatch(conn, name, k, onComplete, false));
            }

            @Override
            public long openOrGet() {
                String k = this.key;
                if (k == null) {
                    throw new IllegalStateException("openOrGet() requires key(...) to be set");
                }
                return caller.run(false, (conn, _) -> createKeyedBatch(conn, name, k, onComplete, true));
            }
        };
    }

    @Override
    public boolean seal(long batchId) {
        return caller.run(false, (conn, afterCommit) -> seal(conn, batchId, afterCommit));
    }

    private boolean seal(Connection conn, long batchId, Consumer<Runnable> afterCommit) throws SQLException {
        boolean sealed = engine.batchStore.seal(conn, batchId);
        if (sealed) {
            TaskStore.Effect completed = engine.batchStore.complete(conn, List.of(batchId));
            afterCommit.accept(() -> engine.announce(completed.topics()));
        } else if (engine.batchStore.list(conn, batchId, false, null, 1).isEmpty()) {
            throw new IllegalArgumentException("Batch " + batchId + " does not exist");
        }
        return sealed;
    }

    @Override
    public Optional<BatchInfo> get(long batchId) {
        return caller.run(true, (conn, _) -> engine.batchStore.list(conn, batchId, false, null, 1)).stream().findFirst();
    }

    @Override
    public Optional<BatchInfo> findByKey(String key) {
        validateKey(key);
        return caller.run(true, (conn, _) -> engine.batchStore.findActiveByKey(conn, key));
    }

    @Override
    public boolean cancel(long batchId) {
        return cancel(batchId, null);
    }

    @Override
    public boolean cancelByKey(String key) {
        return cancelByKey(key, null);
    }

    /** {@code log} is for someone who does it by hand. */
    boolean cancel(long batchId, @Nullable ActionLog log) {
        // Locks tasks before the batch, like a commit does
        boolean stopped = caller.run(false, (conn, _) -> {
            requestCancel(conn, batchId);
            boolean running = engine.batchStore.cancel(conn, batchId);
            if (running && log != null) {
                log.batch(conn, engine.batchStore.list(conn, batchId, false, null, 1).getFirst());
            }
            return running;
        });
        if (!stopped) {
            return false;
        }
        finishCancel(batchId);
        return true;
    }

    /** {@code log} is for someone who does it by hand. */
    boolean cancelByKey(String key, @Nullable ActionLog log) {
        validateKey(key);
        // Reads batch id without locking task_batch, then locks tasks before task_batch, like a commit does
        Long batchId = caller.run(false, (conn, _) -> {
            Optional<BatchInfo> active = engine.batchStore.findActiveByKey(conn, key);
            if (active.isEmpty()) {
                return null;
            }
            long id = active.get().batchId();
            requestCancel(conn, id);
            boolean running = engine.batchStore.cancel(conn, id);
            if (!running) {
                return null;
            }
            if (log != null) {
                log.batch(conn, engine.batchStore.list(conn, id, false, null, 1).getFirst());
            }
            return id;
        });
        if (batchId == null) {
            return false;
        }
        finishCancel(batchId);
        return true;
    }

    private void finishCancel(long batchId) {
        int cancelled;
        do { // in chunks that commit on their own, unless the caller has a transaction open
            cancelled = caller.run(true, (conn, afterCommit) -> {
                TaskStore.Effect effect = TaskStore.Effect.of(engine.db.sql(CANCEL_WAITING).set("batch", batchId)
                    .set("limit", CANCEL_CHUNK).list(conn, TaskStore.Effect::read));
                afterCommit.accept(() -> engine.announce(effect.topics()));
                return effect.tasks();
            });
        } while (cancelled == CANCEL_CHUNK);
        caller.<@Nullable Void>run(true, (conn, _) -> { // of members that joined and started meanwhile
            requestCancel(conn, batchId);
            return null;
        });
    }

    private void requestCancel(Connection conn, long batchId) throws SQLException {
        engine.db.sql(REQUEST_CANCEL).set("batch", batchId).update(conn);
    }

    @Override
    public Pushed pushAll(String name, List<? extends TaskDraft<?>> drafts, TaskDraft<?> onComplete) {
        Objects.requireNonNull(drafts, "drafts");
        TaskDraft<?> callback = validateOnComplete(onComplete);
        validateName(name);
        Map<String, List<Integer>> byTopic = new LinkedHashMap<>();
        for (int i = 0; i < drafts.size(); i++) {
            TaskDraft<?> draft = Objects.requireNonNull(drafts.get(i), "draft");
            draft.toBuilder().batch(1L).build(); // refuses drafts that cannot be members before anything is written
            byTopic.computeIfAbsent(draft.topicName(), _ -> new ArrayList<>()).add(i);
        }
        return caller.run(false, (conn, afterCommit) -> {
            long batchId = createBatch(conn, name, callback);
            PushResult[] results = new PushResult[drafts.size()];
            for (List<Integer> indexes : byTopic.values()) {
                List<PushResult> pushed = push(conn, batchId, members(drafts, indexes, batchId), afterCommit);
                for (int j = 0; j < pushed.size(); j++) {
                    results[indexes.get(j)] = pushed.get(j);
                }
            }
            seal(conn, batchId, afterCommit);
            return new Pushed(batchId, List.of(results));
        });
    }

    /** The drafts of one topic. That their payloads are of its type is checked when they are encoded. */
    @SuppressWarnings("unchecked")
    private static List<TaskDraft<Object>> members(List<? extends TaskDraft<?>> drafts, List<Integer> indexes, long batchId) {
        return indexes.stream().map(i -> (TaskDraft<Object>) drafts.get(i).toBuilder().batch(batchId).build()).toList();
    }

    private <T> List<PushResult> push(Connection conn, long batchId, List<TaskDraft<T>> drafts, Consumer<Runnable> afterCommit)
            throws SQLException {
        List<TaskDraft<T>> intercepted = engine.pushes.intercept(drafts, PushContext.producer());
        String topic = intercepted.getFirst().topicName();
        for (TaskDraft<T> draft : intercepted) {
            if (!Long.valueOf(batchId).equals(draft.batchId())) {
                throw new IllegalStateException("A PushInterceptor changed the batch of a draft on topic '" + topic
                    + "' (expected " + batchId + ", got " + draft.batchId() + ")");
            }
        }
        VardeObserver.PushScope scope = engine.pushes.openScope(topic);
        try {
            PushPath.Pushed pushed = engine.pushes.write(
                conn, engine.pushes.prepare(intercepted, PushContext.producer(), null, scope.systemMeta()), true);
            afterCommit.accept(() -> engine.pushes.announce(pushed));
            engine.pushes.close(scope, null);
            return pushed.results();
        } catch (Throwable t) {
            engine.pushes.close(scope, t);
            throw t;
        }
    }

    private long createBatch(Connection conn, String name, @Nullable TaskDraft<?> onComplete) throws SQLException {
        if (onComplete == null) {
            return engine.batchStore.create(conn, name, null, null);
        }
        PushPath.Prepared callback = encode(onComplete);
        return engine.batchStore.create(
            conn, name, engine.topicStore.idOf(conn, callback.topic(), null), callback.items().getFirst());
    }

    private long createKeyedBatch(
        Connection conn,
        String name,
        String key,
        @Nullable TaskDraft<?> onComplete,
        boolean orGet
    ) throws SQLException {
        @Nullable Integer topicId = null;
        @Nullable EncodedPush callbackItem = null;
        if (onComplete != null) {
            PushPath.Prepared callback = encode(onComplete);
            topicId = engine.topicStore.idOf(conn, callback.topic(), null);
            callbackItem = callback.items().getFirst();
        }
        int attempts = orGet ? OPEN_OR_GET_ATTEMPTS : 1;
        for (int i = 0; i < attempts; i++) {
            Optional<Long> created = engine.batchStore.createIfAbsent(conn, name, key, topicId, callbackItem);
            if (created.isPresent()) {
                return created.get();
            }
            if (!orGet) {
                throw new IllegalStateException("An active batch with key '" + key + "' already exists");
            }
            Optional<BatchInfo> existing = engine.batchStore.findActiveByKey(conn, key);
            if (existing.isPresent()) {
                return existing.get().batchId();
            }
        }
        throw new IllegalStateException(
            "An active batch with key '" + key + "' exists but could not be read in the current transaction");
    }

    private <C> PushPath.Prepared encode(TaskDraft<C> draft) {
        List<TaskDraft<C>> intercepted = engine.pushes.intercept(List.of(draft), PushContext.producer());
        validateOnComplete(intercepted.getFirst());
        return engine.pushes.prepare(intercepted, PushContext.producer(), null, Map.of());
    }

    private static void validateName(String name) {
        if (Objects.requireNonNull(name, "name").isBlank()) {
            throw new IllegalArgumentException("batch name must not be blank");
        }
        EngineSupport.validateNoNul(name, "batch name");
    }

    static String validateKey(String key) {
        if (Objects.requireNonNull(key, "key").isBlank()) {
            throw new IllegalArgumentException("batch key must not be blank");
        }
        EngineSupport.validateNoNul(key, "batch key");
        return key;
    }

    private static TaskDraft<?> validateOnComplete(TaskDraft<?> draft) {
        Objects.requireNonNull(draft, "onComplete");
        if (draft.insertion() != Insertion.APPEND || draft.dedupKey() != null || draft.delay() != null
                || draft.runAt() != null || draft.debounceQuietPeriod() != null || draft.debounceMaxWait() != null
                || draft.ttl() != null || draft.priority() != 0 || draft.suspended()
                || draft.batchId() != null || draft.fairnessKey() != null) {
            throw new IllegalArgumentException("An onComplete task takes an identifier, payload and headers only "
                + "(topic '" + draft.topicName() + "', identifier '" + draft.identifier() + "')");
        }
        return draft;
    }
}
