package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor;

import org.jspecify.annotations.Nullable;

/**
 * {@link Batches} on the engine: in the active {@link TransactionBinding} transaction or a transaction of its own, or
 * on a caller's connection ({@link io.github.khopland.varde.Varde#on(Connection)}).
 */
final class EngineBatches implements Batches {

    /** Members cancelled per statement by {@link #cancel}. */
    private static final int CANCEL_CHUNK = 1_000;

    private final VardeEngine engine;
    private final DataSource dataSource;
    private final @Nullable Connection connection;
    private final @Nullable Consumer<Runnable> afterCallerCommit;

    /** Batches that join the active transaction binding, or run in a transaction of their own. */
    EngineBatches(VardeEngine engine) {
        this(engine, engine.dataSource);
    }

    /** Batches using a specific {@link DataSource} (for example, a query-timeout-wrapped admin one). */
    EngineBatches(VardeEngine engine, DataSource dataSource) {
        this.engine = engine;
        this.dataSource = dataSource;
        this.connection = null;
        this.afterCallerCommit = null;
    }

    /**
     * Batches on the caller's {@code connection} (already schema-wrapped). {@code afterCallerCommit} runs wake-ups once
     * the caller commits: at once in auto-commit, else on {@code Pusher.afterCommit()}.
     */
    EngineBatches(VardeEngine engine, Connection connection, Consumer<Runnable> afterCallerCommit) {
        this.engine = engine;
        this.dataSource = engine.dataSource;
        this.connection = connection;
        this.afterCallerCommit = afterCallerCommit;
    }

    @Override
    public Builder create(String name) {
        validateName(name);
        return new Builder() {
            private @Nullable TaskDraft<?> onComplete;

            @Override
            public Builder onComplete(TaskDraft<?> draft) {
                this.onComplete = validateOnComplete(draft);
                return this;
            }

            @Override
            public long open() {
                TaskDraft<?> callback = onComplete;
                return run(conn -> new Result<>(createBatch(conn, name, callback), List.of()));
            }
        };
    }

    @Override
    public boolean seal(long batchId) {
        return run(conn -> {
            Set<Integer> woken = engine.protocol.batchStore().seal(conn, batchId);
            return woken == null
                ? new Result<>(false, List.of())
                : new Result<>(true, List.of(wake(woken)));
        });
    }

    @Override
    public Optional<BatchInfo> get(long batchId) {
        return run(conn -> new Result<>(engine.protocol.batchStore().get(conn, batchId), List.of()));
    }

    @Override
    public boolean cancel(long batchId) {
        // When we own the transactions (no caller connection or active TransactionBinding), commit markCancelled first
        // and cancel members in separate chunked transactions. That keeps lock order consistent with worker commits
        // (run_queue before task_batch) and avoids AB-BA deadlocks or long-held locks on large batches.
        if (connection == null && engine.transactionBinding.current().isEmpty()) {
            boolean marked = engine.tx.inTransaction(dataSource,
                conn -> engine.protocol.batchStore().markCancelled(conn, batchId));
            if (!marked) {
                return false;
            }
            while (true) {
                PostgresProtocol.TopicEffect effect = engine.tx.inTransaction(dataSource,
                    conn -> engine.protocol.adminStore().cancelBatchMembers(conn, batchId, CANCEL_CHUNK));
                if (!effect.topicIds().isEmpty()) {
                    engine.announceTopics(effect.topicIds());
                }
                if (effect.affected() == 0) {
                    break;
                }
            }
            return true;
        }
        return run(conn -> {
            if (!engine.protocol.batchStore().markCancelled(conn, batchId)) {
                return new Result<>(false, List.of());
            }
            Set<Integer> woken = new HashSet<>();
            while (true) {
                PostgresProtocol.TopicEffect effect =
                    engine.protocol.adminStore().cancelBatchMembers(conn, batchId, CANCEL_CHUNK);
                woken.addAll(effect.topicIds());
                if (effect.affected() == 0) {
                    break;
                }
            }
            return new Result<>(true, List.of(wake(woken)));
        });
    }

    @Override
    public <T> Pushed pushAll(String name, List<TaskDraft<T>> drafts, TaskDraft<?> onComplete) {
        Objects.requireNonNull(drafts, "drafts");
        TaskDraft<?> callback = validateOnComplete(onComplete);
        validateName(name);
        // Validate every draft before opening the batch so a bad draft fails without writing an orphan batch on
        // auto-commit connections.
        Map<String, List<Integer>> byTopic = new LinkedHashMap<>();
        for (int i = 0; i < drafts.size(); i++) {
            TaskDraft<T> draft = Objects.requireNonNull(drafts.get(i), "draft");
            draft.toBuilder().batch(1L).build();
            byTopic.computeIfAbsent(draft.topicName(), _ -> new ArrayList<>()).add(i);
        }
        return run(conn -> {
            long batchId = createBatch(conn, name, callback);
            List<Runnable> afterCommit = new ArrayList<>();
            PushResult[] results = new PushResult[drafts.size()];
            // One push per topic, in the order topics first appear; results go back to the drafts' positions
            for (Map.Entry<String, List<Integer>> entry : byTopic.entrySet()) {
                List<TaskDraft<T>> group = new ArrayList<>(entry.getValue().size());
                for (int idx : entry.getValue()) {
                    group.add(drafts.get(idx).toBuilder().batch(batchId).build());
                }
                List<PushResult> pushed = pushOn(conn, entry.getKey(), batchId, group, afterCommit);
                for (int j = 0; j < pushed.size(); j++) {
                    results[entry.getValue().get(j)] = pushed.get(j);
                }
            }
            Set<Integer> woken = engine.protocol.batchStore().seal(conn, batchId);
            if (woken != null) {
                afterCommit.add(wake(woken));
            }
            return new Result<>(new Pushed(batchId, List.of(results)), afterCommit);
        });
    }

    /** Pushes {@code drafts} (all on {@code topic}) on {@code conn} through the interceptors and observers. */
    private <T> List<PushResult> pushOn(
        Connection conn, String topic, long expectedBatchId, List<TaskDraft<T>> drafts, List<Runnable> afterCommit
    ) {
        List<TaskDraft<T>> intercepted = engine.pushes.interceptPush(drafts, PushInterceptor.PushContext.producer());
        for (TaskDraft<T> draft : intercepted) {
            if (!Long.valueOf(expectedBatchId).equals(draft.batchId())) {
                throw new IllegalStateException("A PushInterceptor changed the batch of a draft on topic '" + topic
                    + "' (expected " + expectedBatchId + ", got " + draft.batchId() + ")");
            }
        }
        VardeObserver.PushScope pushScope = engine.safeOpenPushScope(topic);
        try {
            PushPath.PushOutcome outcome = engine.pushes.pushOnConnection(conn, intercepted, pushScope.systemMeta());
            afterCommit.add(() -> engine.pushes.announceCommitted(outcome));
            return outcome.results();
        } catch (Throwable t) {
            engine.safeScopeError(pushScope, t);
            throw t;
        } finally {
            engine.safeCloseScope(pushScope);
        }
    }

    private long createBatch(Connection conn, String name, @Nullable TaskDraft<?> onComplete) throws SQLException {
        return engine.protocol.batchStore().create(conn, name, onComplete != null ? encode(conn, onComplete) : null);
    }

    private <C> BatchStore.OnComplete encode(Connection conn, TaskDraft<C> draft) throws SQLException {
        TaskDraft<C> intercepted = engine.pushes
            .interceptPush(List.of(draft), PushInterceptor.PushContext.producer())
            .getFirst();
        validateOnComplete(intercepted);
        PayloadCodec<C> codec = engine.pushes.resolveCodec(intercepted.topicName(), intercepted.payloadType());
        PostgresProtocol.EncodedPush e = engine.pushes
            .encodeDraft(intercepted.topicName(), codec, intercepted, null, null, null)
            .encoded();
        // Always resolve against varde.topic rather than trusting engine.topicIds, so a dropped-and-recreated topic
        // never stores a stale id that would silently drop the onComplete task when the batch finishes.
        int topicId = engine.protocol.getOrCreateTopic(conn, intercepted.topicName());
        return new BatchStore.OnComplete(topicId, e.identifier(), e.contentType(), e.payload(), e.headersJson());
    }

    private static void validateName(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("batch name must not be blank");
        }
        EngineSupport.validateNoNul(name, "batch name");
    }

    private static TaskDraft<?> validateOnComplete(TaskDraft<?> draft) {
        Objects.requireNonNull(draft, "onComplete");
        if (draft.insertion() != Insertion.APPEND || draft.dedupKey() != null || draft.delay() != null
            || draft.runAt() != null || draft.ttl() != null || draft.priority() != 0 || draft.suspended()
            || draft.batchId() != null || draft.fairnessKey() != null) {
            throw new IllegalArgumentException("An onComplete task takes an identifier, payload and headers only "
                + "(topic '" + draft.topicName() + "', identifier '" + draft.identifier() + "')");
        }
        return draft;
    }

    private Runnable wake(Set<Integer> topics) {
        return topics.isEmpty() ? () -> {} : () -> engine.announceTopics(topics);
    }

    /**
     * Runs {@code work} on the caller's connection, in the active binding's transaction, or in a transaction of its
     * own, and its wake-ups once that commits.
     */
    private <R> R run(EngineTx.SqlWork<Result<R>> work) {
        Connection callerConnection = connection;
        if (callerConnection != null) {
            Result<R> result = sql(work, callerConnection);
            Consumer<Runnable> after = Objects.requireNonNull(afterCallerCommit);
            for (Runnable r : result.afterCommit()) {
                after.accept(r);
            }
            return result.value();
        }
        Optional<TransactionBinding.ActiveTransaction> activeTx = engine.transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction active = activeTx.get();
            Optional<Connection> bound = active.connection();
            if (bound.isEmpty()) {
                throw new VardeException("Active transaction is not bound to Varde's DataSource");
            }
            Connection conn = bound.get();
            Result<R> result;
            try {
                result = sql(work, SchemaJdbc.wrap(conn, engine.schema));
            } finally {
                active.release(conn);
            }
            for (Runnable r : result.afterCommit()) {
                active.afterCommit(r);
            }
            return result.value();
        }
        Result<R> result = engine.tx.inTransaction(dataSource, work);
        for (Runnable r : result.afterCommit()) {
            r.run();
        }
        return result.value();
    }

    private static <R> Result<R> sql(EngineTx.SqlWork<Result<R>> work, Connection conn) {
        try {
            return work.run(conn);
        } catch (SQLException e) {
            throw new VardeException("Batch operation failed: " + e.getMessage(), e);
        }
    }

    /** A value and what to run once its transaction has committed. */
    private record Result<R>(R value, List<Runnable> afterCommit) {}
}
