package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.AdminAction.Kind;
import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.BatchInfo;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.jspecify.annotations.Nullable;

/** What was done by hand, in {@code varde.admin_action}. An action is written in the transaction that does it. */
final class ActionLog implements AdminHistory {

    private static final Sql RECORD = Sql.load("action/record");
    private static final Sql LATEST = list("TRUE", "1", Integer.toString(AdminAction.MAX_IDS));
    private static final Sql OF_TOPIC = list("a.topic = :topic::text", "1", Integer.toString(AdminAction.MAX_IDS));
    private static final Sql OF_TASK = list("{{> action/of_task}}", "{{> action/place}}", "{{> action/place}}");

    private static Sql list(String where, String first, String last) {
        return Sql.load("action/list", "where", where, "first", first, "last", last);
    }

    /** A task that was changed and, if it was queued again, its copy. */
    record Changed(long taskId, int topicId, @Nullable Long copyId) {
        static Changed read(ResultSet rs) throws SQLException {
            return new Changed(rs.getLong("task_id"), rs.getInt("topic_id"), null);
        }

        static Changed copied(ResultSet rs) throws SQLException {
            return new Changed(rs.getLong("task_id"), rs.getInt("topic_id"), rs.getLong("copy_id"));
        }
    }

    private final VardeEngine engine;
    private final EngineTx tx;
    private final @Nullable String who;
    private final boolean on;

    /** {@code recorded} is false for what Varde does by itself. */
    ActionLog(VardeEngine engine, EngineTx tx, @Nullable String who, boolean recorded) {
        this.engine = engine;
        this.tx = tx;
        this.who = who;
        this.on = recorded && !engine.config.adminHistoryRetention().isZero();
    }

    /** {@code named} is who the call says did it, unless the API was given a name. */
    void topic(Connection conn, Kind kind, String topic, @Nullable String detail, @Nullable String named) throws SQLException {
        if (on) {
            action(kind, detail, named).set("topic", topic).update(conn);
        }
    }

    void batch(Connection conn, BatchInfo batch) throws SQLException {
        if (on) {
            action(Kind.CANCEL_BATCH, batch.name(), null).set("batch", batch.batchId()).set("tasks", batch.pending()).update(conn);
        }
    }

    void tasks(Connection conn, Kind kind, @Nullable String detail, @Nullable String named, List<Changed> changed)
            throws SQLException {
        if (!on || changed.isEmpty()) {
            return;
        }
        List<Db.Call> calls = new ArrayList<>();
        Map<Integer, Map<Long, @Nullable Long>> byTopic = new TreeMap<>();
        for (Changed task : changed) {
            byTopic.computeIfAbsent(task.topicId, _ -> new TreeMap<>()).put(task.taskId, task.copyId);
        }
        byTopic.forEach((topicId, tasks) -> calls.add(action(kind, detail, named).set("topic_id", topicId)
            .set("tasks", tasks.size()).set("task_ids", tasks.keySet())
            .set("copy_ids", tasks.values().stream().allMatch(Objects::nonNull) ? tasks.values() : null)));
        engine.db.run(conn, calls).close();
    }

    private Db.Call action(Kind kind, @Nullable String detail, @Nullable String named) {
        String name = who != null ? who : named;
        return engine.db.sql(RECORD).set("action", kind.name()).set("who", name != null ? EngineSupport.formatText(name) : null)
            .set("node", engine.config.nodeName()).set("detail", detail).set("topic", null).set("topic_id", null)
            .set("batch", null).set("tasks", 0).set("task_ids", null).set("copy_ids", null);
    }

    @Override
    public List<AdminAction> latest(@Nullable Long beforeId, int limit) {
        return read(engine.db.sql(LATEST), beforeId, limit);
    }

    @Override
    public List<AdminAction> ofTopic(String topic, @Nullable Long beforeId, int limit) {
        return read(engine.db.sql(OF_TOPIC).set("topic", Objects.requireNonNull(topic, "topic")), beforeId, limit);
    }

    @Override
    public List<AdminAction> ofTask(long taskId, @Nullable Long beforeId, int limit) {
        return read(engine.db.sql(OF_TASK).set("task", taskId), beforeId, limit);
    }

    private List<AdminAction> read(Db.Call call, @Nullable Long beforeId, int limit) {
        call.set("before", beforeId).set("limit", EngineAdmin.checkLimit(limit));
        return tx.auto(conn -> call.list(conn, rs -> AdminAction.builder(rs.getLong("id"), Db.time(rs, "at"),
                kind(rs.getString("action")), rs.getString("node"))
            .topic(rs.getString("topic")).batchId(Db.id(rs, "batch_id")).who(rs.getString("who")).detail(rs.getString("detail"))
            .tasks(rs.getInt("tasks")).taskIds(Db.ids(rs, "task_ids")).copyIds(Db.ids(rs, "copy_ids")).build()));
    }

    private static Kind kind(String name) {
        for (Kind kind : Kind.values()) {
            if (kind.name().equals(name)) {
                return kind;
            }
        }
        return Kind.OTHER;
    }
}
