package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Lets one of Varde's own extension modules write its tables together with the tasks it pushes. Internal: not part of
 * the public API.
 */
public final class ExtensionStore {

    /** Reads the results of the statements given to {@link #write}. */
    @FunctionalInterface
    public interface Reader<R extends @Nullable Object> {
        R read(Db.Results results) throws SQLException;
    }

    /** A task to push with {@link #write}. */
    public static final class Push {
        private final PushPath.Prepared prepared;

        private Push(PushPath.Prepared prepared) {
            this.prepared = prepared;
        }
    }

    /** A node's claim on a task that it handles, to give to {@link #heldBy}. {@link Task#findContext} has it. */
    public static final class Claim {
        private final TaskStore.Held held;

        Claim(TaskStore.Held held) {
            this.held = held;
        }
    }

    private static final Sql RECORD_ACTION = Sql.load("action/record");

    private final VardeEngine engine;
    private final EngineTx tx;
    private final @Nullable CallerTx caller;

    private ExtensionStore(VardeEngine engine, EngineTx tx, @Nullable CallerTx caller) {
        this.engine = engine;
        this.tx = tx;
        this.caller = caller;
    }

    public static ExtensionStore of(ExtensionContext context) {
        VardeEngine engine = (VardeEngine) context.varde();
        return new ExtensionStore(engine, engine.tx, null);
    }

    public ExtensionStore withQueryTimeout(Duration timeout) {
        return new ExtensionStore(engine, tx.withQueryTimeout(timeout), caller);
    }

    /** Works on {@code connection}, whose owner commits and then calls {@link #committed}. */
    public ExtensionStore on(Connection connection) {
        return new ExtensionStore(engine, tx, new CallerTx(engine, connection));
    }

    /** Works in the transaction that is open on this thread, if there is one. */
    public ExtensionStore joined() {
        CallerTx open = new CallerTx(engine, null);
        return caller == null && open.isOpen() ? new ExtensionStore(engine, tx, open) : this;
    }

    /** Whether this works in a transaction that someone else commits. */
    public boolean isJoined() {
        return caller != null;
    }

    public void committed() {
        if (caller != null) {
            caller.committed();
        }
    }

    public Db.Call sql(Sql sql) {
        return engine.db.sql(sql);
    }

    /** Returns an {@code admin_action} insert call to include in {@link #write}, or null if admin history is disabled. */
    public Db.@Nullable Call adminActionCall(
        AdminAction.Kind kind, String topic, @Nullable String who, @Nullable String detail
    ) {
        if (engine.config.adminHistoryRetention().isZero()) {
            return null;
        }
        return engine.db.sql(RECORD_ACTION)
            .set("action", kind.name())
            .set("who", who != null ? EngineSupport.formatText(who) : null)
            .set("node", engine.config.nodeName())
            .set("detail", detail)
            .set("topic", topic)
            .set("topic_id", null)
            .set("batch", null)
            .set("tasks", 0)
            .set("task_ids", null)
            .set("copy_ids", null);
    }

    /** Sets the parameters {@code held_ids}, {@code held_nodes}, {@code held_claims} and {@code held_created}, one claim per item. */
    public Db.Call heldBy(Db.Call call, List<Claim> claims) {
        return call.column("held_ids", claims, claim -> claim.held.taskId()).column("held_nodes", claims, claim -> claim.held.node())
            .column("held_claims", claims, claim -> claim.held.claims()).column("held_created", claims, claim -> claim.held.createdAt());
    }

    /** The headers that work which starts on this thread gets. */
    public Map<String, String> inheritedHeaders() {
        return engine.config.headers().here();
    }

    /** Those of {@code headers} that are handed on. */
    public Map<String, String> propagatedHeaders(Map<String, String> headers) {
        return engine.config.headers().of(headers);
    }

    /** Runs a part of what the handler of {@code task} does, on a thread where nothing says so. For the test kit. */
    public void runFor(Task<?> task, Runnable code) {
        engine.testHooks.runFor(task, code);
    }

    /** Runs code for something other than a task that has {@code headers}: what it pushes inherits them, and none of others. */
    public <R extends @Nullable Object, X extends Throwable> R callWithHeaders(
        Map<String, String> headers, ScopedValue.CallableOp<R, X> code
    ) throws X {
        if (headers.isEmpty() && engine.config.headers().names().isEmpty()) {
            return code.call();
        }
        VardeObserver.Scope scope = engine.observed(VardeObserver.Scope.NOOP, () -> engine.config.observer().openHeaderScope(headers));
        try {
            return TopicScope.callWithOnlyHeaders(propagatedHeaders(headers), code);
        } finally {
            engine.observe(scope::close);
        }
    }

    public <T> List<T> list(Db.Call call, Db.Row<T> row) {
        return caller != null ? caller.run(true, (conn, _) -> call.list(conn, row)) : tx.auto(conn -> call.list(conn, row));
    }

    public <T> @Nullable T one(Db.Call call, Db.Row<T> row) {
        List<T> rows = list(call, row);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    /** Pushes a task and tells whether it was a new one. */
    public PushResult push(TaskDraft<?> draft) {
        return engine.pushes.push(caller != null ? caller : new CallerTx(engine, null), List.of(draft)).getFirst();
    }

    /** Encodes a draft on the thread that wants to push it, where its trace context is. */
    public Push prepare(TaskDraft<?> draft) {
        VardeObserver.PushScope scope = engine.pushes.openScope(draft.topicName());
        try {
            return new Push(engine.pushes.prepare(
                engine.pushes.intercept(List.of(draft), PushContext.producer()), PushContext.producer(), null, scope.systemMeta()));
        } finally {
            engine.pushes.close(scope, null);
        }
    }

    /**
     * Runs {@code calls} and pushes {@code tasks} in one transaction, and in one round trip when every push is a new
     * task without a deduplication key or batch. Repeats it after an error that did not commit anything.
     */
    public <R extends @Nullable Object> R write(List<Db.Call> calls, List<Push> tasks, Reader<R> reader) {
        Map<String, PushPath.Prepared> byTopic = new LinkedHashMap<>();
        tasks.forEach(task -> byTopic.merge(task.prepared.topic(), task.prepared, PushPath.Prepared::and));
        List<PushPath.Prepared> pushes = List.copyOf(byTopic.values());
        boolean pipelined = pushes.stream().allMatch(
            push -> TaskStore.isPlain(push.items()) && engine.topicIds.containsKey(push.topic()));
        List<PushPath.Pushed> pushed = new ArrayList<>();
        EngineTx.Work<R> work = conn -> {
            pushed.clear();
            return pipelined ? pipeline(conn, calls, pushes, pushed, reader) : oneByOne(conn, calls, pushes, pushed, reader);
        };
        if (caller != null) {
            return caller.run(pipelined, (conn, afterCommit) -> {
                R result = work.run(conn);
                afterCommit.accept(() -> pushed.forEach(engine.pushes::announce));
                return result;
            });
        }
        R result = tx.retrying(pipelined, () -> engine.closed, work);
        pushed.forEach(engine.pushes::announce);
        return result;
    }

    private <R extends @Nullable Object> R pipeline(
        Connection conn, List<Db.Call> calls, List<PushPath.Prepared> pushes, List<PushPath.Pushed> pushed, Reader<R> reader
    ) throws SQLException {
        List<Db.Call> all = new ArrayList<>(calls);
        List<Integer> topics = new ArrayList<>();
        for (PushPath.Prepared push : pushes) {
            Integer topic = engine.topicIds.get(push.topic());
            topics.add(topic != null ? topic : -1);
            all.add(engine.tasks.append(topics.getLast(), push.items()));
        }
        List<PushPath.Prepared> missed = new ArrayList<>();
        R result;
        try (Db.Results results = engine.db.run(conn, all)) {
            result = reader.read(results);
            for (int i = 0; i < pushes.size(); i++) {
                List<PushResult> tasks = TaskStore.appended(results);
                if (tasks.isEmpty()) {
                    missed.add(pushes.get(i));
                } else {
                    pushed.add(engine.pushes.pushed(pushes.get(i), topics.get(i), tasks));
                }
            }
        }
        for (PushPath.Prepared push : missed) { // someone deleted the topic, so push again to a new one
            engine.topicIds.remove(push.topic());
            pushed.add(engine.pushes.write(conn, push, true));
        }
        return result;
    }

    private <R extends @Nullable Object> R oneByOne(
        Connection conn, List<Db.Call> calls, List<PushPath.Prepared> pushes, List<PushPath.Pushed> pushed, Reader<R> reader
    ) throws SQLException {
        R result;
        try (Db.Results results = engine.db.run(conn, calls)) {
            result = reader.read(results);
        }
        for (PushPath.Prepared push : pushes) {
            pushed.add(engine.pushes.write(conn, push, true));
        }
        return result;
    }
}
