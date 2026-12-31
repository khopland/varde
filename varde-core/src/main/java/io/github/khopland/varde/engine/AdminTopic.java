package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminAction.Kind;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.VardeAdmin.CompletedTask;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeAdmin.DeadLetterGroup;
import io.github.khopland.varde.VardeAdmin.DeadLetterTask;
import io.github.khopland.varde.VardeAdmin.DeletedTopic;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.OutcomeCursor;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TopicInUseException;
import io.github.khopland.varde.VardeAdmin.TopicStats;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.ActionLog.Changed;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** Per-topic admin operations for {@link EngineAdmin}. */
final class AdminTopic implements TopicAdmin {

    private static final int CHUNK = 5_000;

    private static final Sql PROGRESS = Sql.load("node/progress");
    private static final Sql DEAD_LETTERS_AFTER = Sql.load("admin/dead_letters_after");
    private static final Sql DEAD_LETTER_GROUPS = Sql.load("admin/dead_letter_groups");
    static final Sql CONCURRENCIES = Sql.load("admin/concurrencies");
    private static final Sql SET_CONCURRENCY = Sql.load("admin/set_concurrency");
    private static final Sql CLEAR_CONCURRENCY = Sql.load("admin/clear_concurrency");
    private static final Sql PAUSE = Sql.load("topic/pause");
    private static final Sql RESUME_TOPIC = Sql.load("topic/resume");
    private static final Sql IN_USE = Sql.load("topic/in_use");
    private static final Sql SCHEDULES = Sql.load("topic/schedules");
    private static final Sql DELETE_TOPIC = Sql.load("topic/delete");
    static final Sql DELETE_HISTORY = Sql.load("topic/delete_history");

    private final EngineAdmin admin;
    private final String topic;

    AdminTopic(EngineAdmin admin, String topic) {
        this.admin = admin;
        this.topic = topic;
    }

    static ConcurrencyOverride concurrency(ResultSet rs) throws SQLException {
        return ConcurrencyOverride.builder(rs.getString("name"), Db.time(rs, "updated_at"))
            .perNode(rs.getObject("per_node", Integer.class))
            .globalMax(rs.getObject("global_max", Integer.class))
            .batchSize(rs.getObject("batch_size", Integer.class))
            .updatedBy(rs.getString("updated_by"))
            .build();
    }

    @Override
    public TopicStats stats() {
        return EngineAdmin.first(admin.snapshots(topic))
            .map(s -> new TopicStats(s.ready(), s.active(), s.scheduled(), s.deadLetter(), s.suspended()))
            .orElse(new TopicStats(0, 0, 0, 0, 0));
    }

    @Override
    public TaskAdmin tasks(long... taskIds) {
        return admin.taskOps.byIds(topic, taskIds);
    }

    @Override
    public boolean pause(@Nullable String reason, @Nullable String pausedBy) {
        String why = EngineAdmin.text(reason);
        String by = admin.named(pausedBy);
        return changeTopic(Kind.PAUSE_TOPIC, why, by, admin.db.sql(PAUSE).set("topic", topic).set("reason", why).set("by", by));
    }

    @Override
    public boolean resume() {
        List<Integer> resumed = admin.tx.tx(conn -> {
            List<Integer> ids = admin.db.sql(RESUME_TOPIC).set("topic", topic).list(conn, rs -> rs.getInt(1));
            if (!ids.isEmpty()) {
                admin.log.topic(conn, Kind.RESUME_TOPIC, topic, null, null);
            }
            return ids;
        });
        admin.engine.announce(resumed);
        return !resumed.isEmpty();
    }

    @Override
    public List<DeadLetterTask> deadLetters(int limit) {
        return admin.history(topic, List.of(AdminTarget.DEAD), null, null, null, limit, rs -> deadLetter(topic, rs));
    }

    @Override
    public List<DeadLetterTask> deadLetters(long afterTaskId, int limit) {
        return admin.list(admin.db.sql(DEAD_LETTERS_AFTER).set("topic", topic).set("after", afterTaskId)
            .set("limit", EngineAdmin.checkLimit(limit)), rs -> deadLetter(topic, rs));
    }

    @Override
    public List<DeadLetterGroup> deadLetterGroups(int limit) {
        return admin.list(admin.db.sql(DEAD_LETTER_GROUPS).set("topic", topic).set("limit", EngineAdmin.checkLimit(limit)), rs ->
            new DeadLetterGroup(rs.getString("signature"), rs.getLong("tasks"),
                Db.time(rs, "oldest_dead_at"), Db.time(rs, "newest_dead_at"),
                rs.getLong("sample_task_id"), rs.getString("sample_identifier"), rs.getString("sample_error")));
    }

    @Override
    public List<QueuedTask> queuedTasks(@Nullable QueueState state, long afterTaskId, int limit) {
        AdminTarget all = AdminTarget.of(SelectorScope.QUEUE,
            TaskSelector.builder(topic).state(state).afterTaskId(afterTaskId).limit(1).build());
        List<QueuedTask> tasks = admin.list(all.bind(admin.db.sql(EngineAdmin.listSql(SelectorScope.QUEUE)))
            .set("limit", EngineAdmin.checkLimit(limit)),
            rs -> QueuedTask.builder(rs.getLong("id"), topic, rs.getString("identifier"),
                    QueueState.valueOf(rs.getString("state").toUpperCase(Locale.ROOT)),
                    Db.time(rs, "created_at"), Db.time(rs, "run_at"))
                .priority(rs.getInt("priority"))
                .claims(rs.getInt("claims"))
                .failures(rs.getInt("failures"))
                .expiresAt(Db.instant(rs, "expires_at"))
                .nodeName(rs.getString("node"))
                .cancelRequestedAt(Db.instant(rs, "cancel_requested_at"))
                .suspendReason(rs.getString("last_error"))
                .build());
        Map<Long, TaskProgress> progress = progress(tasks.stream()
            .filter(t -> t.state() == QueueState.ACTIVE).map(t -> new Claim(t.taskId(), t.claims())).toList());
        return progress.isEmpty() ? tasks : tasks.stream()
            .map(t -> t.toBuilder().progress(progress.get(t.taskId())).build())
            .toList();
    }

    @Override
    public List<QueuedTask> activeTasks(int limit) {
        return queuedTasks(QueueState.ACTIVE, 0, limit);
    }

    @Override
    public List<CompletedTask> recentOutcomes(int limit) {
        return outcomes(Instant.EPOCH, admin.engine.now().plus(EngineSupport.MAX_DELAY), null, null, limit);
    }

    @Override
    public List<CompletedTask> outcomes(
        Instant from, Instant to, @Nullable Outcome outcome, @Nullable OutcomeCursor before, int limit
    ) {
        EngineAdmin.checkWindow(from, to);
        List<Short> outcomes =
            outcome != null ? List.of(Codes.of(outcome)) : Codes.allOutcomes();
        return admin.history(topic, outcomes, from, to, before, limit, rs -> CompletedTask.builder(rs.getLong("task_id"), topic,
                rs.getString("identifier"), Codes.outcome(rs.getShort("outcome")), Db.time(rs, "created_at"), Db.time(rs, "completed_at"))
            .claims(rs.getInt("claims")).failures(rs.getInt("failures")).lastError(rs.getString("last_error"))
            .discardReason(rs.getString("discard_reason")).discardedBy(rs.getString("discarded_by")).build());
    }

    @Override
    public OutcomeCounts outcomeCounts(Instant from, Instant to) {
        return EngineAdmin.first(admin.counts(topic, from, to)).orElseGet(() -> new OutcomeCounts(topic, from, to, Map.of()));
    }

    @Override
    public List<Long> pushRaw(List<ManualTask> tasks) {
        if (Objects.requireNonNull(tasks, "tasks").isEmpty()) {
            return List.of();
        }
        VardeObserver.PushScope scope = admin.engine.pushes.openScope(topic);
        try {
            String meta = HeadersJson.encodeNullable(scope.systemMeta());
            PushPath.Prepared prepared =
                new PushPath.Prepared(topic, List.of(), tasks.stream().map(task -> encode(task, meta)).toList());
            PushPath.Pushed pushed = admin.tx.tx(conn -> {
                PushPath.Pushed written = admin.engine.pushes.write(conn, prepared, true);
                admin.log.tasks(conn, Kind.PUSH, null, null,
                    written.results().stream().map(result -> new Changed(result.taskId(), written.topicId(), null)).toList());
                return written;
            });
            admin.engine.pushes.announce(pushed);
            admin.engine.pushes.close(scope, null);
            return pushed.results().stream().map(PushResult::taskId).toList();
        } catch (Throwable t) {
            admin.engine.pushes.close(scope, t);
            throw t;
        }
    }

    @Override
    public Optional<ConcurrencyOverride> concurrency() {
        return EngineAdmin.first(admin.list(admin.db.sql(CONCURRENCIES).set("topic", topic), AdminTopic::concurrency));
    }

    @Override
    public ConcurrencyOverride setConcurrency(ConcurrencyOverride.Spec spec) {
        Objects.requireNonNull(spec, "spec");
        Db.Call set = admin.db.sql(SET_CONCURRENCY)
            .set("topic", topic)
            .set("per_node", spec.perNode())
            .set("global_max", spec.globalMax())
            .set("batch_size", spec.batchSize())
            .set("updated_by", admin.named(null));
        List<ConcurrencyOverride> saved = admin.tx.tx(conn -> {
            List<ConcurrencyOverride> rows = set.list(conn, AdminTopic::concurrency);
            if (!rows.isEmpty()) {
                admin.log.topic(conn, Kind.SET_CONCURRENCY, topic, concurrencyDetail(spec), null);
            }
            return rows;
        });
        return EngineAdmin.first(saved).orElseThrow(() -> new IllegalArgumentException("Unknown topic: " + topic));
    }

    static String concurrencyDetail(ConcurrencyOverride.Spec spec) {
        List<String> parts = new ArrayList<>(3);
        if (spec.perNode() != null) {
            parts.add(spec.perNode() + " per node");
        }
        if (spec.globalMax() != null) {
            parts.add(spec.globalMax() + " global");
        }
        if (spec.batchSize() != null) {
            parts.add("batch " + spec.batchSize());
        }
        return String.join(", ", parts);
    }

    @Override
    public boolean clearConcurrency() {
        return changeTopic(Kind.CLEAR_CONCURRENCY, null, null, admin.db.sql(CLEAR_CONCURRENCY).set("topic", topic));
    }

    @Override
    public Optional<DeletedTopic> delete() {
        if (admin.engine.topics.containsKey(topic)) {
            throw new TopicInUseException("Topic '" + topic + "' is registered on this node;"
                + " remove it from every node's configuration before deleting it");
        }
        // The first piece goes with the topic: once that is gone, a node that starts deletes what is left, and nobody counts it
        record Deletion(int id, List<Integer> removed) {}
        Deletion deletion = admin.tx.<@Nullable Deletion>tx(conn -> {
            Integer id = deleteTopic(conn, topic);
            return id == null ? null : new Deletion(id, deleteHistory(id).list(conn, rs -> rs.getInt(1)));
        });
        if (deletion == null) {
            return Optional.empty();
        }
        admin.engine.topicIds.remove(topic, deletion.id);
        long deadLetters = 0;
        long outcomes = 0;
        List<Integer> removed = deletion.removed;
        while (true) {
            deadLetters += removed.stream().filter(o -> o == TaskStore.DEAD).count();
            outcomes += removed.stream().filter(o -> o != TaskStore.DEAD && o != 0).count();
            if (removed.size() < CHUNK) {
                return Optional.of(new DeletedTopic(topic, deadLetters, outcomes));
            }
            removed = admin.list(deleteHistory(deletion.id), rs -> rs.getInt(1));
        }
    }

    private EncodedPush encode(ManualTask task, @Nullable String meta) {
        EngineSupport.validateNoNul(Objects.requireNonNull(task, "task").identifier(), "identifier");
        admin.engine.pushes.checkSize(topic, task.payload());
        if (task.suspended() && task.insertion() == Insertion.COALESCE) {
            throw new IllegalArgumentException(
                "A suspended task cannot be pushed with COALESCE (identifier '" + task.identifier() + "')");
        }
        return new EncodedPush(task.identifier(), task.contentType(), task.payload(), HeadersJson.encodeNullable(task.headers()),
            meta, task.insertion(), (short) 0, null, null, task.runAt(), null, null, null, null, null, task.suspended(),
            task.suspended() ? EngineAdmin.text(task.suspendReason()) : null, null, false);
    }

    private record Claim(long taskId, int claims) {}

    /**
     * What running tasks last said about their progress. This node knows of its own at once; of the others' it knows what
     * their last heartbeat sent. Each is about the claim that holds the task now, or left out.
     */
    private Map<Long, TaskProgress> progress(List<Claim> running) {
        if (running.isEmpty()) {
            return Map.of();
        }
        Map<Long, TaskProgress> found = new HashMap<>();
        List<Long> elsewhere = new ArrayList<>();
        for (Claim claim : running) {
            ActiveTaskHandle<?> task = admin.engine.activeTasks.get(claim.taskId());
            TaskProgress local = task != null && task.row.claimToken() == claim.claims() && task.node == admin.engine.lease.id
                ? task.progress() : null;
            if (local != null) {
                found.put(claim.taskId(), local);
            } else {
                elsewhere.add(claim.taskId());
            }
        }
        if (!elsewhere.isEmpty()) {
            for (Map.Entry<Long, TaskProgress> entry : admin.list(admin.db.sql(PROGRESS).set("ids", elsewhere), rs -> Map.entry(rs.getLong("task_id"),
                new TaskProgress(Math.clamp(rs.getInt("percent"), 0, 100), rs.getString("detail"),
                    Instant.ofEpochMilli(rs.getLong("reported_ms")))))) {
                found.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }
        return found;
    }

    private static DeadLetterTask deadLetter(String topic, ResultSet rs) throws SQLException {
        return DeadLetterTask.builder(rs.getLong("task_id"), topic, rs.getString("identifier"),
                Db.time(rs, "created_at"), Db.time(rs, "completed_at"))
            .claims(rs.getInt("claims")).failures(rs.getInt("failures")).contentType(rs.getString("content_type"))
            .payload(rs.getBytes("payload")).headers(HeadersJson.decode(rs.getString("headers")))
            .lastError(rs.getString("last_error")).build();
    }

    private Db.Call deleteHistory(int topicId) {
        return admin.db.sql(DELETE_HISTORY).set("topic", topicId).set("limit", CHUNK);
    }

    private @Nullable Integer deleteTopic(Connection conn, String name) throws SQLException {
        TopicStore.Stored stored = admin.engine.topicStore.lock(conn, name);
        if (stored == null) {
            return null;
        }
        record InUse(boolean queued, boolean batches, boolean hasSchedules, @Nullable String handledBy) {}
        InUse use = admin.db.sql(IN_USE).set("topic", stored.id())
            .list(conn, rs -> new InUse(rs.getBoolean(1), rs.getBoolean(2), rs.getBoolean(3), rs.getString(4)))
            .getFirst();
        if (use.handledBy != null) {
            throw new TopicInUseException("Topic '" + name + "' is handled by the running node " + use.handledBy
                + "; deploy every node without it before deleting the topic");
        }
        if (use.queued) {
            throw new TopicInUseException("Topic '" + name
                + "' still has ready, scheduled or active tasks; cancel them or let them finish before deleting the topic");
        }
        if (use.batches) {
            throw new TopicInUseException("Topic '" + name + "' receives the onComplete task of a batch that has not "
                + "completed; seal and finish or cancel the batch before deleting the topic");
        }
        List<String> schedules =
            use.hasSchedules ? admin.db.sql(SCHEDULES).set("topic", name).list(conn, rs -> rs.getString(1)) : List.of();
        if (!schedules.isEmpty()) {
            throw new TopicInUseException("Topic '" + name + "' is the target of recurring schedule(s) " + schedules
                + "; delete them before deleting the topic");
        }
        admin.db.sql(DELETE_TOPIC).set("topic", stored.id()).update(conn);
        admin.log.topic(conn, Kind.DELETE_TOPIC, name, null, null);
        admin.engine.notifyTopicDeleted(conn, name);
        return stored.id();
    }

    /** Whether {@code change} changed the topic. */
    private boolean changeTopic(Kind kind, @Nullable String detail, @Nullable String named, Db.Call change) {
        return admin.tx.tx(conn -> {
            boolean changed = change.update(conn) > 0;
            if (changed) {
                admin.log.topic(conn, kind, topic, detail, named);
            }
            return changed;
        });
    }
}
