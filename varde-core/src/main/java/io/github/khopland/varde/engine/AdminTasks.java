package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminAction.Kind;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin.DecodeCheck;
import io.github.khopland.varde.VardeAdmin.ReplayResult;
import io.github.khopland.varde.VardeAdmin.ReviveOptions;
import io.github.khopland.varde.VardeAdmin.ReviveResult;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TaskSummary;
import io.github.khopland.varde.engine.ActionLog.Changed;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** Task-level mutations (suspend, resume, reschedule, cancel, revive, discard, replay) for {@link EngineAdmin}. */
final class AdminTasks {

    private static final String WAITING = "q.node_id IS NULL AND q.stage IN (0, 2)";

    /** One statement for tasks named by id, which waits for them, and one for tasks that a selector picks. */
    private record Op(Sql byId, Sql bulk) {
        /** Changes queued tasks that match {@code eligible}. */
        static Op change(String set, String eligible) {
            return new Op(change(set, eligible, ""), change(set, eligible, "SKIP LOCKED"));
        }

        private static Sql change(String set, String eligible, String wait) {
            return EngineAdmin.target("admin/change", "run_queue", eligible + " AND {{> admin/queued}}", "wait", wait, "set", set);
        }

        /** Changes dead letters. */
        static Op dead(String file, String... slots) {
            return new Op(deadSql(file, "", slots), deadSql(file, "SKIP LOCKED", slots));
        }

        private static Sql deadSql(String file, String wait, String... slots) {
            String[] all = Arrays.copyOf(slots, slots.length + 2);
            all[slots.length] = "wait";
            all[slots.length + 1] = wait;
            return EngineAdmin.target(file, "task_outcome", "q.outcome = 6 AND {{> admin/finished}}", all);
        }

        Sql of(AdminTarget target) {
            return target.isBulk() ? bulk : byId;
        }
    }

    private static Sql requestCancel(String wait, String where) {
        return EngineAdmin.target("task/request_cancel", "run_queue", where + "{{> admin/queued}}", "wait", wait, "returning",
            "RETURNING q.task_id, q.topic_id, q.node_id IS NOT NULL AS running");
    }

    private static final Op SUSPEND = Op.change("stage = 3, suspend_reason = :reason::text, "
        + "lane_slot = CASE WHEN t.ordering = 1 THEN -q.task_id END", WAITING);
    private static final Op RESUME = Op.change("{{> admin/resume}}", "q.stage = 3");
    /** To a time that has passed: runs scheduled tasks now. */
    private static final Op RESCHEDULE = Op.change("""
        stage = CASE WHEN :run_at::timestamptz > :now THEN 2 ELSE 0 END, run_at = GREATEST(:run_at::timestamptz, :now),
            suspend_reason = CASE WHEN :run_at::timestamptz > :now THEN q.suspend_reason END,
            lane_slot = CASE WHEN t.ordering = 1 AND q.claims > 0 AND :run_at::timestamptz > :now THEN -q.task_id END""",
        "q.node_id IS NULL AND q.stage IN (0, 2) AND CASE WHEN :run_at::timestamptz > :now "
            + "THEN q.stage = 0 OR q.run_at <> :run_at::timestamptz ELSE q.stage = 2 END");
    private static final Op REPRIORITIZE = Op.change("priority = :priority::smallint", WAITING
        + " AND q.priority <> :priority::smallint AND NOT EXISTS (SELECT 1 FROM varde.topic s WHERE s.id = q.topic_id AND s.ordering = 1)");
    private static final Op REQUEST_CANCEL = new Op(requestCancel("", ""),
        requestCancel("SKIP LOCKED", "(q.node_id IS NULL OR q.cancel_requested_at IS NULL) AND "));
    private static final Sql CANCEL_WAITING = TaskStore.finish("2", "q.task_id = ANY (:ids::bigint[])", TaskStore.BY_ID, "");

    private static final Op DISCARD = Op.dead("admin/discard");
    private static final Op REVIVE = Op.dead("task/copy", "source", "{{> task/dead_source}}",
        "pick", "{{target}} FOR UPDATE OF q {{wait}}");
    private static final Sql REPLAY = EngineAdmin.target("task/copy", "task_outcome", "{{> admin/finished}}",
        "source", "{{> admin/replay_source}}");
    private static final Sql NEW_PAYLOAD = Sql.load("admin/new_payload");

    private final EngineAdmin admin;

    AdminTasks(EngineAdmin admin) {
        this.admin = admin;
    }

    TaskAdmin byIds(@Nullable String topic, long... taskIds) {
        long[] ids = taskIds.clone();
        return new Selection(scope -> AdminTarget.ids(scope, topic, ids), null);
    }

    TaskAdmin bySelector(TaskSelector selector) {
        Objects.requireNonNull(selector, "selector");
        return new Selection(scope -> AdminTarget.of(scope, selector), selector);
    }

    @FunctionalInterface
    private interface Change {
        /** Adds topics that have more tasks to run now, besides those of the tasks it returns, to {@code woken}. */
        List<Changed> apply(Connection conn, Set<Integer> woken) throws SQLException;
    }

    private List<Changed> change(Kind kind, @Nullable String detail, AdminTarget target, Change change) {
        return change(kind, detail, null, target, change);
    }

    private List<Changed> change(
        Kind kind, @Nullable String detail, @Nullable String named, AdminTarget target, Change change
    ) {
        if (target.isEmpty()) {
            return List.of();
        }
        Set<Integer> woken = new LinkedHashSet<>();
        List<Changed> changed = admin.tx.tx(conn -> {
            List<Changed> tasks = change.apply(conn, woken);
            admin.log.tasks(conn, kind, detail, named, tasks);
            return tasks;
        });
        changed.forEach(task -> woken.add(task.topicId()));
        admin.engine.announce(woken);
        return changed;
    }

    private List<Changed> run(Connection conn, Op op, AdminTarget target, String name, @Nullable Object value)
            throws SQLException {
        return target.bind(admin.db.sql(op.of(target))).set(name, value).list(conn, Changed::read);
    }

    private int suspend(AdminTarget target, @Nullable String reason) {
        String why = EngineAdmin.text(reason);
        return change(Kind.SUSPEND, why, target, (conn, _) -> run(conn, SUSPEND, target, "reason", why)).size();
    }

    private int resume(AdminTarget target) {
        return change(Kind.RESUME, null, target, (conn, _) -> {
            Savepoint before = conn.setSavepoint();
            try {
                return run(conn, RESUME, target, "coalesces", true);
            } catch (SQLException e) {
                if (!PSQLState.UNIQUE_VIOLATION.getState().equals(e.getSQLState())) {
                    throw e;
                }
                conn.rollback(before); // a COALESCE push came in between, so these run as tasks of their own
                return run(conn, RESUME, target, "coalesces", false);
            }
        }).size();
    }

    private int reschedule(AdminTarget target, Instant runAt) {
        boolean now = runAt.equals(Instant.EPOCH);
        int changed = change(now ? Kind.RUN_NOW : Kind.RESCHEDULE, now ? null : "to " + runAt, target,
            (conn, _) -> run(conn, RESCHEDULE, target, "run_at", runAt)).size();
        if (changed > 0) {
            admin.engine.dueAt(runAt);
        }
        return changed;
    }

    private int reprioritize(AdminTarget target, int priority) {
        if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
            throw new IllegalArgumentException("priority out of smallint range: " + priority);
        }
        return change(Kind.REPRIORITIZE, "to " + priority, target,
            (conn, _) -> run(conn, REPRIORITIZE, target, "priority", (short) priority)).size();
    }

    private int cancel(AdminTarget target) {
        return change(Kind.CANCEL, null, target, (conn, woken) -> {
            List<Long> waiting = new ArrayList<>();
            List<Changed> marked = target.bind(admin.db.sql(REQUEST_CANCEL.of(target))).list(conn, rs -> {
                Changed task = Changed.read(rs);
                if (!rs.getBoolean("running")) {
                    waiting.add(task.taskId());
                }
                return task;
            });
            if (!waiting.isEmpty()) {
                woken.addAll(admin.engine.completing(conn, TaskStore.Effect.of(admin.db.sql(CANCEL_WAITING).set("ids", waiting)
                    .set("limit", null).list(conn, TaskStore.Effect::read))).topics());
            }
            return marked;
        }).size();
    }

    private static Optional<Long> copy(List<Changed> tasks) {
        return EngineAdmin.first(tasks).map(Changed::copyId);
    }

    private int revive(AdminTarget target) {
        return revive(target, ReviveOptions.immediate()).revived();
    }

    private static @Nullable Long stepMicros(ReviveOptions options) {
        Double rate = options.ratePerSecond();
        return rate == null ? null : Math.max(1L, Math.round(1_000_000.0 * options.burst() / rate));
    }

    private static Db.Call bindPacing(Db.Call call, ReviveOptions options) {
        return call.set("start_at", options.startAt())
            .set("step_us", stepMicros(options))
            .set("burst", options.burst());
    }

    private static Instant computeNextRunAt(ReviveOptions options, @Nullable Instant firstRunAt, int count, Instant fallback) {
        Long stepUs = stepMicros(options);
        if (stepUs == null || count == 0 || firstRunAt == null) {
            return options.startAt() != null ? options.startAt() : fallback;
        }
        long ticks = ((long) count + options.burst() - 1) / options.burst();
        return firstRunAt.plus(Duration.of(stepUs, ChronoUnit.MICROS).multipliedBy(ticks));
    }

    private ReviveResult revive(AdminTarget target, ReviveOptions options) {
        Objects.requireNonNull(options, "options");
        String detail = options.ratePerSecond() != null
            ? String.format(Locale.ROOT, "at %.2f/s (burst %d)", options.ratePerSecond(), options.burst())
            : null;
        Instant[] earliest = {null};
        List<Changed> changed = change(Kind.REVIVE, detail, target, (conn, _) ->
            bindPacing(target.bind(admin.db.sql(REVIVE.of(target))), options).list(conn, rs -> {
                Instant runAt = Db.time(rs, "run_at");
                if (earliest[0] == null || runAt.isBefore(earliest[0])) {
                    earliest[0] = runAt;
                }
                return Changed.copied(rs);
            }));
        if (!changed.isEmpty() && options.ratePerSecond() != null && earliest[0] != null) {
            admin.engine.dueAt(earliest[0]);
        }
        return new ReviveResult(changed.size(),
            computeNextRunAt(options, earliest[0], changed.size(), admin.engine.now()));
    }

    <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload) {
        Objects.requireNonNull(topic, "topic");
        PayloadCodec<T> codec = admin.engine.pushes.codec(topic.name(), topic.payloadType());
        byte[] payload = newPayload != null ? codec.encode(newPayload) : null;
        if (payload != null) {
            codec.decode(payload, codec.contentType()); // a payload that its handler cannot read would only die again
        }
        return revive(topic.name(), taskId, codec.contentType(), payload);
    }

    Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload) {
        Objects.requireNonNull(contentType, "contentType");
        Optional<String> topic = admin.find(taskId).filter(task -> task.state().equals("dead_letter")).map(TaskSummary::topic);
        if (topic.isEmpty()) {
            return Optional.empty();
        }
        InternalTopic<?> registered = admin.engine.topics.get(topic.get());
        // A producer may know the topic by a looser type than its handler does
        PayloadCodec<?> codec = registered != null && registered.hasWorker() ? codecOf(registered) : null;
        if (codec != null && newPayload != null) {
            String error = decodeError(codec, newPayload, contentType);
            if (error != null) {
                throw new IllegalArgumentException("The handler of topic '" + topic.get() + "' cannot read this payload: " + error);
            }
        }
        return revive(topic.get(), taskId, contentType, newPayload);
    }

    private Optional<Long> revive(String topic, long taskId, String contentType, byte @Nullable [] payload) {
        admin.engine.pushes.checkSize(topic, payload);
        AdminTarget target = AdminTarget.ids(SelectorScope.DEAD_LETTER, topic, taskId);
        return copy(change(Kind.REVIVE, "with a new payload", target, (conn, _) -> {
            List<Changed> revived = bindPacing(target.bind(admin.db.sql(REVIVE.of(target))), ReviveOptions.immediate())
                .list(conn, Changed::copied);
            for (Changed task : revived) {
                admin.db.sql(NEW_PAYLOAD).set("task", task.copyId()).set("content_type", contentType).set("payload", payload).update(conn);
            }
            return revived;
        }));
    }

    List<DecodeCheck> checkDecode(SelectorScope scope, TaskSelector selector) {
        Objects.requireNonNull(scope, "scope");
        InternalTopic<?> registered = admin.engine.topics.get(Objects.requireNonNull(selector, "selector").topic());
        PayloadCodec<?> codec = registered != null ? codecOf(registered) : null;
        if (codec == null) {
            throw new IllegalStateException(registered == null
                ? "This node does not know topic '" + selector.topic() + "', so it cannot tell how to read its payloads"
                : "This node has no codec for the payloads of topic '" + selector.topic() + "'");
        }
        return admin.list(AdminTarget.of(scope, selector).bind(admin.db.sql(EngineAdmin.payloadsSql(scope))), rs -> {
            byte[] payload = rs.getBytes("payload");
            String contentType = rs.getString("content_type");
            return new DecodeCheck(rs.getLong("task_id"), contentType, payload == null ? null : decodeError(codec, payload, contentType));
        });
    }

    private @Nullable PayloadCodec<?> codecOf(InternalTopic<?> topic) {
        return admin.engine.config.codecs().codecFor(topic.name(), topic.payloadType());
    }

    private static @Nullable String decodeError(PayloadCodec<?> codec, byte[] payload, String contentType) {
        try {
            codec.decode(payload, contentType);
            return null;
        } catch (RuntimeException e) {
            return e.toString();
        }
    }

    private int discard(AdminTarget target, @Nullable String reason, @Nullable String discardedBy) {
        Map<String, String> audit = new LinkedHashMap<>();
        String why = EngineAdmin.text(reason);
        if (why != null) {
            audit.put("discard_reason", why);
        }
        String by = admin.named(discardedBy);
        if (by != null) {
            audit.put("discarded_by", by);
        }
        return change(Kind.DISCARD, why, by, target, (conn, _) -> run(conn, DISCARD, target, "audit", HeadersJson.encode(audit))).size();
    }

    private List<Changed> replay(AdminTarget target, @Nullable Instant completedAt) {
        Db.Call call = bindPacing(target.bind(admin.db.sql(REPLAY)), ReviveOptions.immediate());
        if (completedAt != null) {
            call.set("finished_from", completedAt).set("finished_to", completedAt.plusNanos(1_000));
        }
        return change(Kind.REPLAY, null, target, (conn, _) -> call.list(conn, Changed::copied));
    }

    Optional<Long> replay(long taskId) {
        return copy(replay(AdminTarget.ids(SelectorScope.OUTCOME, null, taskId), null));
    }

    Optional<Long> replay(long taskId, Instant completedAt) {
        Objects.requireNonNull(completedAt, "completedAt");
        return copy(replay(AdminTarget.ids(SelectorScope.OUTCOME, null, taskId), completedAt));
    }

    ReplayResult replay(TaskSelector selector) {
        List<Changed> tasks = replay(AdminTarget.of(SelectorScope.OUTCOME, selector), null);
        return new ReplayResult(tasks.size(), tasks.isEmpty() ? selector.afterTaskId() : tasks.getLast().taskId());
    }

    private void refuseSingular(String name) {
        TopicStore.Stored topic = admin.tx.<TopicStore.@Nullable Stored>auto(conn -> admin.engine.topicStore.find(conn, name));
        if (topic != null && Ordering.SINGULAR.name().equals(topic.settings().get("ordering"))) {
            throw new IllegalArgumentException("reprioritize is not supported on SINGULAR topic '" + name
                + "': per-key order is (priority, task id) and must not change once pushed");
        }
    }

    /** Some tasks, whose rows are looked up again by every call. */
    private final class Selection implements TaskAdmin {

        private final Function<SelectorScope, AdminTarget> target;
        private final @Nullable TaskSelector selector;

        Selection(Function<SelectorScope, AdminTarget> target, @Nullable TaskSelector selector) {
            this.target = target;
            this.selector = selector;
        }

        private AdminTarget queued() {
            return target.apply(SelectorScope.QUEUE);
        }

        private AdminTarget dead() {
            return target.apply(SelectorScope.DEAD_LETTER);
        }

        @Override
        public int revive() {
            return AdminTasks.this.revive(dead());
        }

        @Override
        public ReviveResult revive(ReviveOptions options) {
            return AdminTasks.this.revive(dead(), options);
        }

        @Override
        public int discard(@Nullable String reason, @Nullable String discardedBy) {
            return AdminTasks.this.discard(dead(), reason, discardedBy);
        }

        @Override
        public int runNow() {
            return AdminTasks.this.reschedule(queued(), Instant.EPOCH);
        }

        @Override
        public int cancel() {
            return AdminTasks.this.cancel(queued());
        }

        @Override
        public int reschedule(Instant runAt) {
            return AdminTasks.this.reschedule(queued(), Objects.requireNonNull(runAt, "runAt"));
        }

        @Override
        public int reprioritize(int priority) {
            AdminTarget tasks = queued();
            if (selector != null) {
                refuseSingular(selector.topic());
            }
            return AdminTasks.this.reprioritize(tasks, priority);
        }

        @Override
        public int suspend(@Nullable String reason) {
            return AdminTasks.this.suspend(queued(), reason);
        }

        @Override
        public int resume() {
            return AdminTasks.this.resume(selector != null ? AdminTarget.of(SelectorScope.QUEUE, selector, true) : queued());
        }
    }
}
