package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminAction.Kind;
import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.BatchAdmin;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.JsonPatch;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TaskExplanation.Reason;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.ActionLog.Changed;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** {@link VardeAdmin} for one node. Its writes commit on their own, whatever transaction the caller has open. */
final class EngineAdmin implements VardeAdmin {

    private static final int CHUNK = 5_000;
    private static final int MAX_NODES = 200;
    private static final String WAITING = "q.node_id IS NULL AND q.stage IN (0, 2)";

    /** One statement for tasks named by id, which waits for them, and one for tasks that a selector picks. */
    private record Op(Sql byId, Sql bulk) {
        /** Changes queued tasks that match {@code eligible}. */
        static Op change(String set, String eligible) {
            return new Op(change(set, eligible, ""), change(set, eligible, "SKIP LOCKED"));
        }

        private static Sql change(String set, String eligible, String wait) {
            return target("admin/change", "run_queue", eligible + " AND {{> admin/queued}}", "wait", wait, "set", set);
        }

        /** Changes dead letters. */
        static Op dead(String file, String... slots) {
            return new Op(deadSql(file, "", slots), deadSql(file, "SKIP LOCKED", slots));
        }

        private static Sql deadSql(String file, String wait, String... slots) {
            String[] all = Arrays.copyOf(slots, slots.length + 2);
            all[slots.length] = "wait";
            all[slots.length + 1] = wait;
            return target(file, "task_outcome", "q.outcome = 6 AND {{> admin/finished}}", all);
        }

        Sql of(AdminTarget target) {
            return target.isBulk() ? bulk : byId;
        }
    }

    /** Loads a statement whose {@code target} slot selects tasks from {@code table}. */
    private static Sql target(String file, String table, String where, String... slots) {
        return targetSorted("ASC", file, table, where, slots);
    }

    private static Sql targetSorted(String direction, String file, String table, String where, String... slots) {
        List<String> all = new ArrayList<>(List.of(slots));
        all.addAll(List.of("target", "{{> admin/selector}}", "table", table, "where", where, "direction", direction));
        return Sql.load(file, all.toArray(String[]::new));
    }

    private static Sql requestCancel(String wait, String where) {
        return target("task/request_cancel", "run_queue", where + "{{> admin/queued}}", "wait", wait, "returning",
            "RETURNING q.task_id, q.topic_id, q.node_id IS NOT NULL AS running");
    }

    private static final Op SUSPEND = Op.change("stage = 3, suspend_reason = :reason::text, "
        + "lane_slot = CASE WHEN t.ordering = 1 THEN -q.task_id END", WAITING);
    private static final Op RESUME = Op.change("{{> admin/resume}}", "q.stage = 3");
    /** To a time that has passed: runs scheduled tasks now. */
    private static final Op RESCHEDULE = Op.change("""
        stage = CASE WHEN :run_at::timestamptz > :now THEN 2 ELSE 0 END, run_at = GREATEST(:run_at::timestamptz, :now),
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
        "pick", "{{target}} FOR UPDATE OF q {{wait}}", "revives", "0");
    private static final Sql REPLAY = target("task/copy", "task_outcome", "{{> admin/finished}}", "source", "{{> admin/replay_source}}");
    private static final Sql NEW_PAYLOAD = Sql.load("admin/new_payload");
    private static final Sql PROGRESS = Sql.load("node/progress");
    private static final Sql DEAD_PAYLOADS = target("admin/dead_payloads", "task_outcome", "q.outcome = 6 AND {{> admin/finished}}",
        "lock", "");
    private static final Sql DEAD_PAYLOADS_LOCKED = target("admin/dead_payloads", "task_outcome", "q.outcome = 6 AND {{> admin/finished}}",
        "lock", "FOR UPDATE SKIP LOCKED");
    private static final Sql DEAD_LETTER_GROUPS = Sql.load("admin/dead_letter_groups");

    private static final Map<SelectorScope, Sql> COUNT = new EnumMap<>(SelectorScope.class);
    private static final Map<SelectorScope, Sql> LIST = new EnumMap<>(SelectorScope.class);
    private static final Map<SelectorScope, Sql> LIST_NEWEST_FIRST = new EnumMap<>(SelectorScope.class);

    static {
        for (SelectorScope scope : SelectorScope.values()) {
            String table = scope == SelectorScope.QUEUE ? "run_queue" : "task_outcome";
            String where = scope == SelectorScope.QUEUE ? "{{> admin/queued}}"
                : scope == SelectorScope.DEAD_LETTER ? "q.outcome = 6 AND {{> admin/finished}}" : "{{> admin/finished}}";
            COUNT.put(scope, target("admin/count", table, where));
            LIST.put(scope, target("admin/tasks", table, where, "where", "v.id = ANY (ARRAY({{target}}))", "order", "ASC"));
            LIST_NEWEST_FIRST.put(scope, targetSorted("DESC", "admin/tasks", table, where,
                "where", "v.id = ANY (ARRAY({{target}}))", "order", "DESC"));
        }
    }

    private static final Sql FIND = tasks("v.id = :task::bigint", "ASC");
    private static final Sql EXPLAIN = Sql.load("admin/explain");
    /** So many of the tasks ahead of one are counted. */
    private static final int MOST_AHEAD = 10_000;
    private static final Sql LINEAGE = tasks("v.id = :task::bigint OR v.root_id = :task::bigint", "ASC");
    private static final Sql SEARCH = tasks("v.identifier = :identifier::text", "DESC");
    private static final Sql HISTORY = Sql.load("admin/history");
    private static final Sql DEAD_LETTERS_AFTER = Sql.load("admin/dead_letters_after");
    private static final Sql OUTCOME_COUNTS = Sql.load("admin/outcome_counts");
    private static final Sql SNAPSHOTS = Sql.load("admin/queue_snapshots");
    private static final Sql TOPICS = Sql.load("admin/topics");
    private static final Sql NODES = Sql.load("node/list");
    private static final Sql ATTEMPT_ERRORS = Sql.load("admin/attempt_errors");
    private static final Sql REPRO_TASK = Sql.load("admin/repro_task");
    private static final Sql TASK_BEFORE = Sql.load("admin/nearest_task", "side", "<=", "order", "DESC");
    private static final Sql TASK_AFTER = Sql.load("admin/nearest_task", "side", ">=", "order", "ASC");
    private static final Sql INDEX_STATS = Sql.load("admin/index_stats");
    private static final Sql RATE_LIMITS = Sql.load("admin/rate_limits");
    private static final Sql SET_RATE_LIMIT = Sql.load("admin/set_rate_limit");
    private static final Sql CLEAR_RATE_LIMIT = Sql.load("admin/clear_rate_limit");
    private static final Sql CONCURRENCIES = Sql.load("admin/concurrencies");
    private static final Sql SET_CONCURRENCY = Sql.load("admin/set_concurrency");
    private static final Sql CLEAR_CONCURRENCY = Sql.load("admin/clear_concurrency");
    private static final Sql PAUSE = Sql.load("topic/pause");
    private static final Sql RESUME_TOPIC = Sql.load("topic/resume");
    private static final Sql IN_USE = Sql.load("topic/in_use");
    private static final Sql SCHEDULES = Sql.load("topic/schedules");
    private static final Sql DELETE_BUCKETS = Sql.load("topic/delete_buckets");
    private static final Sql DELETE_TOPIC = Sql.load("topic/delete");
    static final Sql DELETE_HISTORY = Sql.load("topic/delete_history");

    private static Sql tasks(String where, String order) {
        return Sql.load("admin/tasks", "where", where, "order", order);
    }

    private final VardeEngine engine;
    private final EngineTx tx;
    private final Db db;
    private final @Nullable String who;
    private final boolean recorded;
    private final ActionLog log;

    EngineAdmin(VardeEngine engine) {
        this(engine, engine.tx, null, true);
    }

    /** {@code recorded} is false for what Varde does by itself, which is not history. */
    EngineAdmin(VardeEngine engine, EngineTx tx, @Nullable String who, boolean recorded) {
        this.engine = engine;
        this.tx = tx;
        this.db = engine.db;
        this.who = who;
        this.recorded = recorded;
        this.log = new ActionLog(engine, tx, who, recorded);
    }

    @Override
    public VardeAdmin withQueryTimeout(Duration timeout) {
        return new EngineAdmin(engine, tx.withQueryTimeout(timeout), who, recorded);
    }

    @Override
    public VardeAdmin by(String name) {
        if (Objects.requireNonNull(name, "name").isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        return new EngineAdmin(engine, tx, name, recorded);
    }

    @Override
    public AdminHistory history() {
        return log;
    }

    @Override
    public TopicAdmin topic(String topic) {
        if (Objects.requireNonNull(topic, "topic").isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        return new OneTopic(topic);
    }

    @Override
    public TaskAdmin tasks(long... taskIds) {
        return byIds(null, taskIds);
    }

    private TaskAdmin byIds(@Nullable String topic, long... taskIds) {
        long[] ids = taskIds.clone();
        return new Tasks(scope -> AdminTarget.ids(scope, topic, ids), null);
    }

    @Override
    public TaskAdmin tasks(Selector selector) {
        Objects.requireNonNull(selector, "selector");
        return new Tasks(scope -> AdminTarget.of(scope, selector), selector);
    }

    @Override
    public BatchAdmin batches() {
        return new AllBatches();
    }

    @Override
    public ClusterAdmin cluster() {
        return new Cluster();
    }

    static int checkLimit(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return limit;
    }

    private <R> List<R> list(Db.Call call, Db.Row<R> row) {
        return tx.auto(conn -> call.list(conn, row));
    }

    private static <R> Optional<R> first(List<R> rows) {
        return rows.stream().findFirst();
    }

    // ---- queued tasks ----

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
        List<Changed> changed = tx.tx(conn -> {
            List<Changed> tasks = change.apply(conn, woken);
            log.tasks(conn, kind, detail, named, tasks);
            return tasks;
        });
        changed.forEach(task -> woken.add(task.topicId()));
        engine.announce(woken);
        return changed;
    }

    private List<Changed> run(Connection conn, Op op, AdminTarget target, String name, @Nullable Object value)
            throws SQLException {
        return target.bind(db.sql(op.of(target))).set(name, value).list(conn, Changed::read);
    }

    private static @Nullable String text(@Nullable String text) {
        return text != null ? EngineSupport.formatText(text) : null;
    }

    private int suspend(AdminTarget target, @Nullable String reason) {
        String why = text(reason);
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
            engine.housekeeper.dueAt(runAt);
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
            List<Changed> marked = target.bind(db.sql(REQUEST_CANCEL.of(target))).list(conn, rs -> {
                Changed task = Changed.read(rs);
                if (!rs.getBoolean("running")) {
                    waiting.add(task.taskId());
                }
                return task;
            });
            if (!waiting.isEmpty()) {
                woken.addAll(engine.completing(conn, TaskStore.Effect.of(db.sql(CANCEL_WAITING).set("ids", waiting)
                    .set("limit", null).list(conn, TaskStore.Effect::read))).topics());
            }
            return marked;
        }).size();
    }

    private List<Long> pushRaw(String topic, List<ManualTask> tasks) {
        if (Objects.requireNonNull(tasks, "tasks").isEmpty()) {
            return List.of();
        }
        VardeObserver.PushScope scope = engine.pushes.openScope(topic);
        try {
            String meta = HeadersJson.encodeNullable(scope.systemMeta());
            PushPath.Prepared prepared =
                new PushPath.Prepared(topic, List.of(), tasks.stream().map(task -> encode(topic, task, meta)).toList());
            PushPath.Pushed pushed = tx.tx(conn -> {
                PushPath.Pushed written = engine.pushes.write(conn, prepared, true);
                log.tasks(conn, Kind.PUSH, null, null,
                    written.results().stream().map(result -> new Changed(result.taskId(), written.topicId(), null)).toList());
                return written;
            });
            engine.pushes.announce(pushed);
            engine.pushes.close(scope, null);
            return pushed.results().stream().map(PushResult::taskId).toList();
        } catch (Throwable t) {
            engine.pushes.close(scope, t);
            throw t;
        }
    }

    private EncodedPush encode(String topic, ManualTask task, @Nullable String meta) {
        EngineSupport.validateNoNul(Objects.requireNonNull(task, "task").identifier(), "identifier");
        engine.pushes.checkSize(topic, task.payload());
        if (task.suspended() && task.insertion() == Insertion.COALESCE) {
            throw new IllegalArgumentException(
                "A suspended task cannot be pushed with COALESCE (identifier '" + task.identifier() + "')");
        }
        return new EncodedPush(task.identifier(), task.contentType(), task.payload(), HeadersJson.encodeNullable(task.headers()),
            meta, task.insertion(), (short) 0, null, null, task.runAt(), null, null, null, null, task.suspended(),
            task.suspended() ? text(task.suspendReason()) : null, null, false);
    }

    // ---- progress ----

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
            ActiveTaskHandle<?> task = engine.activeTasks.get(claim.taskId());
            TaskProgress local = task != null && task.row.claimToken() == claim.claims() && task.node == engine.lease.id
                ? task.progress() : null;
            if (local != null) {
                found.put(claim.taskId(), local);
            } else {
                elsewhere.add(claim.taskId());
            }
        }
        if (!elsewhere.isEmpty()) {
            for (Map.Entry<Long, TaskProgress> entry : list(db.sql(PROGRESS).set("ids", elsewhere), rs -> Map.entry(rs.getLong("task_id"),
                new TaskProgress(Math.clamp(rs.getInt("percent"), 0, 100), rs.getString("detail"),
                    Instant.ofEpochMilli(rs.getLong("reported_ms")))))) {
                found.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }
        return found;
    }

    // ---- dead letters and other finished tasks ----

    private static Optional<Long> copy(List<Changed> tasks) {
        return first(tasks).map(Changed::copyId);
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
        return firstRunAt.plus(Duration.ofNanos(ticks * stepUs * 1_000L));
    }

    private ReviveResult revive(AdminTarget target, ReviveOptions options) {
        Objects.requireNonNull(options, "options");
        String detail = options.ratePerSecond() != null
            ? String.format(Locale.ROOT, "at %.2f/s (burst %d)", options.ratePerSecond(), options.burst())
            : null;
        Instant[] earliest = {null};
        List<Changed> changed = change(Kind.REVIVE, detail, target, (conn, _) ->
            bindPacing(target.bind(db.sql(REVIVE.of(target))), options).list(conn, rs -> {
                Instant runAt = Db.time(rs, "run_at");
                if (earliest[0] == null || runAt.isBefore(earliest[0])) {
                    earliest[0] = runAt;
                }
                return Changed.copied(rs);
            }));
        if (!changed.isEmpty() && options.ratePerSecond() != null && earliest[0] != null) {
            engine.housekeeper.dueAt(earliest[0]);
        }
        return new ReviveResult(changed.size(),
            computeNextRunAt(options, earliest[0], changed.size(), engine.now()), List.of());
    }

    @Override
    public <T> Optional<Long> reviveWithPayload(Class<? extends TopicSpec<T>> topic, long taskId, @Nullable T newPayload) {
        SpecResolver.TopicDescriptor<T> resolved = SpecResolver.resolveTopic(topic);
        PayloadCodec<T> codec = engine.pushes.codec(resolved.name(), resolved.payloadType());
        byte[] payload = newPayload != null ? codec.encode(newPayload) : null;
        if (payload != null) {
            codec.decode(payload, codec.contentType()); // a payload that its handler cannot read would only die again
        }
        return revive(resolved.name(), taskId, codec.contentType(), payload);
    }

    @Override
    public Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload) {
        Objects.requireNonNull(contentType, "contentType");
        Optional<String> topic = find(taskId).filter(task -> task.state().equals("dead_letter")).map(TaskSummary::topic);
        if (topic.isEmpty()) {
            return Optional.empty();
        }
        PayloadCodec<?> codec = localCodec(topic.get());
        if (codec != null && newPayload != null) {
            String error = decodeError(codec, newPayload, contentType);
            if (error != null) {
                throw new IllegalArgumentException("The handler of topic '" + topic.get() + "' cannot read this payload: " + error);
            }
        }
        return revive(topic.get(), taskId, contentType, newPayload);
    }

    private Optional<Long> revive(String topic, long taskId, String contentType, byte @Nullable [] payload) {
        engine.pushes.checkSize(topic, payload);
        AdminTarget target = AdminTarget.ids(SelectorScope.DEAD_LETTER, topic, taskId);
        return copy(change(Kind.REVIVE, "with a new payload", target, (conn, _) -> {
            List<Changed> revived = bindPacing(target.bind(db.sql(REVIVE.of(target))), ReviveOptions.immediate())
                .list(conn, Changed::copied);
            for (Changed task : revived) {
                db.sql(NEW_PAYLOAD).set("task", task.copyId()).set("content_type", contentType).set("payload", payload).update(conn);
            }
            return revived;
        }));
    }

    private PayloadCodec<?> requireLocalCodec(String topic) {
        PayloadCodec<?> codec = localCodec(topic);
        if (codec == null) {
            throw new IllegalStateException("This node does not run the handler of topic '" + topic
                + "', so it does not know how to read its payloads");
        }
        return codec;
    }

    @Override
    public List<DecodeCheck> checkDecode(Selector selector) {
        PayloadCodec<?> codec = requireLocalCodec(Objects.requireNonNull(selector, "selector").topic());
        AdminTarget target = AdminTarget.of(SelectorScope.DEAD_LETTER, selector);
        return list(target.bind(db.sql(DEAD_PAYLOADS)), rs -> {
            byte[] payload = rs.getBytes("payload");
            String contentType = rs.getString("content_type");
            return new DecodeCheck(rs.getLong("task_id"), contentType, payload == null ? null : decodeError(codec, payload, contentType));
        });
    }

    @Override
    public PatchPreview previewPatch(Selector selector, JsonPatch patch) {
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(patch, "patch");
        JsonPatchEngine.requireJackson();
        PayloadCodec<?> codec = requireLocalCodec(selector.topic());
        AdminTarget target = AdminTarget.of(SelectorScope.DEAD_LETTER, selector);
        @SuppressWarnings("ArrayRecordComponent")
        record Row(long taskId, String contentType, byte @Nullable [] payload) {}
        List<Row> rows = list(target.bind(db.sql(DEAD_PAYLOADS)),
            rs -> new Row(rs.getLong("task_id"), rs.getString("content_type"), rs.getBytes("payload")));
        int valid = 0;
        int invalid = 0;
        int skippedNonJson = 0;
        List<PatchSample> samples = new ArrayList<>();
        int validSamples = 0;
        int invalidSamples = 0;
        for (Row row : rows) {
            if (!"json".equals(row.contentType()) || row.payload() == null) {
                skippedNonJson++;
                if (invalidSamples < 50) {
                    samples.add(new PatchSample(row.taskId(), row.contentType(), null, null,
                        row.payload() == null ? "Empty payload" : "Non-JSON content type: " + row.contentType()));
                    invalidSamples++;
                }
                continue;
            }
            String before = new String(row.payload(), java.nio.charset.StandardCharsets.UTF_8);
            try {
                byte[] patched = JsonPatchEngine.apply(row.payload(), patch);
                engine.pushes.checkSize(selector.topic(), patched);
                String after = new String(patched, java.nio.charset.StandardCharsets.UTF_8);
                String error = decodeError(codec, patched, row.contentType());
                if (error == null) {
                    valid++;
                    if (validSamples < 20) {
                        samples.add(new PatchSample(row.taskId(), row.contentType(), before, after, null));
                        validSamples++;
                    }
                } else {
                    invalid++;
                    if (invalidSamples < 50) {
                        samples.add(new PatchSample(row.taskId(), row.contentType(), before, after, error));
                        invalidSamples++;
                    }
                }
            } catch (RuntimeException e) {
                invalid++;
                if (invalidSamples < 50) {
                    samples.add(new PatchSample(row.taskId(), row.contentType(), before, null, e.getMessage() != null ? e.getMessage() : e.toString()));
                    invalidSamples++;
                }
            }
        }
        return new PatchPreview(rows.size(), valid, invalid, skippedNonJson, samples);
    }

    @Override
    public ReviveResult reviveWithPatch(
        Selector selector, JsonPatch patch, PatchFailureMode mode, ReviveOptions options
    ) {
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(patch, "patch");
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(options, "options");
        JsonPatchEngine.requireJackson();
        PayloadCodec<?> codec = requireLocalCodec(selector.topic());
        AdminTarget target = AdminTarget.of(SelectorScope.DEAD_LETTER, selector);
        @SuppressWarnings("ArrayRecordComponent")
        record Row(long taskId, String contentType, byte @Nullable [] payload) {}
        List<Long> skipped = new ArrayList<>();
        Instant[] earliest = {null};
        String detail = "with JSON patch (" + patch.operations().size() + " ops)"
            + (options.ratePerSecond() != null
                ? String.format(Locale.ROOT, " at %.2f/s", options.ratePerSecond()) : "");
        Set<Integer> woken = new LinkedHashSet<>();
        List<Changed> revived = tx.tx(conn -> {
            List<Row> rows = target.bind(db.sql(DEAD_PAYLOADS_LOCKED)).list(conn,
                rs -> new Row(rs.getLong("task_id"), rs.getString("content_type"), rs.getBytes("payload")));
            if (rows.isEmpty()) {
                return List.of();
            }
            Map<Long, byte[]> patchedPayloads = new LinkedHashMap<>();
            List<Long> validIds = new ArrayList<>();
            for (Row row : rows) {
                if (!"json".equals(row.contentType()) || row.payload() == null) {
                    skipped.add(row.taskId());
                    continue;
                }
                try {
                    byte[] patched = JsonPatchEngine.apply(row.payload(), patch);
                    engine.pushes.checkSize(selector.topic(), patched);
                    String error = decodeError(codec, patched, row.contentType());
                    if (error != null) {
                        skipped.add(row.taskId());
                    } else {
                        patchedPayloads.put(row.taskId(), patched);
                        validIds.add(row.taskId());
                    }
                } catch (RuntimeException e) {
                    skipped.add(row.taskId());
                }
            }
            if (mode == PatchFailureMode.ABORT_BATCH && !skipped.isEmpty()) {
                return List.of();
            }
            if (validIds.isEmpty()) {
                return List.of();
            }
            AdminTarget validTarget = AdminTarget.ids(SelectorScope.DEAD_LETTER, selector.topic(),
                validIds.stream().mapToLong(Long::longValue).toArray());
            List<Changed> copied = bindPacing(validTarget.bind(db.sql(REVIVE.of(validTarget))), options).list(conn, rs -> {
                Instant runAt = Db.time(rs, "run_at");
                if (earliest[0] == null || runAt.isBefore(earliest[0])) {
                    earliest[0] = runAt;
                }
                return Changed.copied(rs);
            });
            for (Changed task : copied) {
                byte[] bytes = patchedPayloads.get(task.taskId());
                if (bytes != null) {
                    db.sql(NEW_PAYLOAD).set("task", task.copyId()).set("content_type", "json").set("payload", bytes).update(conn);
                }
            }
            log.tasks(conn, Kind.REVIVE, detail, null, copied);
            return copied;
        });
        revived.forEach(task -> woken.add(task.topicId()));
        engine.announce(woken);
        if (!revived.isEmpty() && options.ratePerSecond() != null && earliest[0] != null) {
            engine.housekeeper.dueAt(earliest[0]);
        }
        return new ReviveResult(revived.size(),
            computeNextRunAt(options, earliest[0], revived.size(), engine.now()), skipped);
    }

    /** The codec that this node's handler for the topic reads payloads with, or null if this node does not run it. */
    private @Nullable PayloadCodec<?> localCodec(String topic) {
        Integer id = engine.topicIds.get(topic);
        TopicWorker<?> worker = id != null ? engine.workers.get(id) : null;
        return worker != null ? worker.codec() : null;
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
        String why = text(reason);
        if (why != null) {
            audit.put("discard_reason", why);
        }
        String by = named(discardedBy);
        if (by != null) {
            audit.put("discarded_by", by);
        }
        return change(Kind.DISCARD, why, by, target, (conn, _) -> run(conn, DISCARD, target, "audit", HeadersJson.encode(audit))).size();
    }

    /** Who a call says did it, or else who this API is used by. */
    private @Nullable String named(@Nullable String name) {
        return text(name != null ? name : who);
    }

    private List<Changed> replay(AdminTarget target, @Nullable Instant completedAt) {
        Db.Call call = bindPacing(target.bind(db.sql(REPLAY)), ReviveOptions.immediate());
        if (completedAt != null) {
            call.set("finished_from", completedAt).set("finished_to", completedAt.plusNanos(1_000));
        }
        return change(Kind.REPLAY, null, target, (conn, _) -> call.list(conn, Changed::copied));
    }

    @Override
    public Optional<Long> replay(long taskId) {
        return copy(replay(AdminTarget.ids(SelectorScope.OUTCOME, null, taskId), null));
    }

    @Override
    public Optional<Long> replay(long taskId, Instant completedAt) {
        Objects.requireNonNull(completedAt, "completedAt");
        return copy(replay(AdminTarget.ids(SelectorScope.OUTCOME, null, taskId), completedAt));
    }

    @Override
    public ReplayResult replay(Selector selector) {
        List<Changed> tasks = replay(AdminTarget.of(SelectorScope.OUTCOME, selector), null);
        return new ReplayResult(tasks.size(), tasks.isEmpty() ? selector.afterTaskId() : tasks.getLast().taskId());
    }

    private <R> List<R> history(
        String topic, List<Short> outcomes, @Nullable Instant from, @Nullable Instant to, @Nullable OutcomeCursor before,
        int limit, Db.Row<R> row
    ) {
        return list(db.sql(HISTORY).set("topic", topic).set("outcomes", outcomes)
            .set("from", from).set("to", to).set("before_time", before != null ? before.completedAt() : null)
            .set("before_id", before != null ? before.taskId() : null).set("limit", checkLimit(limit)), row);
    }

    private static DeadLetterTask deadLetter(String topic, ResultSet rs) throws SQLException {
        return new DeadLetterTask(rs.getLong("task_id"), topic, rs.getString("identifier"), rs.getInt("claims"),
            rs.getInt("failures"), Db.time(rs, "created_at"), Db.time(rs, "completed_at"), rs.getString("content_type"),
            rs.getBytes("payload"), HeadersJson.decode(rs.getString("headers")), rs.getString("last_error"));
    }

    private static void checkWindow(Instant from, Instant to) {
        if (Objects.requireNonNull(from, "from").isAfter(Objects.requireNonNull(to, "to"))) {
            throw new IllegalArgumentException("from must not be after to");
        }
    }

    private List<OutcomeCounts> counts(@Nullable String topic, Instant from, Instant to) {
        checkWindow(from, to);
        Map<String, Map<Outcome, Long>> byTopic = new LinkedHashMap<>();
        list(db.sql(OUTCOME_COUNTS).set("topic", topic).set("from", from).set("to", to), rs ->
            byTopic.computeIfAbsent(rs.getString("name"), _ -> new EnumMap<>(Outcome.class))
                .merge(Outcome.fromCode(rs.getShort("outcome")), rs.getLong("tasks"), Long::sum));
        return byTopic.entrySet().stream().map(e -> new OutcomeCounts(e.getKey(), from, to, e.getValue())).toList();
    }

    // ---- lists ----

    static TaskSummary summary(ResultSet rs) throws SQLException {
        return new TaskSummary(rs.getLong("id"), rs.getString("topic"), rs.getString("identifier"), rs.getString("state"),
            rs.getInt("claims"), rs.getInt("failures"), Db.id(rs, "parent_id"), Db.id(rs, "root_id"), Db.time(rs, "created_at"),
            Db.instant(rs, "completed_at"), rs.getString("last_error"), HeadersJson.decode(rs.getString("headers")),
            rs.getString("discard_reason"), rs.getString("discarded_by"));
    }

    @Override
    public Optional<TaskSummary> find(long taskId) {
        return first(list(db.sql(FIND).set("task", taskId).set("limit", 1), EngineAdmin::summary));
    }

    @Override
    public Diagnosis diagnose() {
        return new EngineDiagnosis(engine, EngineDiagnosis.Limits.DEFAULT).diagnose();
    }

    @Override
    public Optional<TaskExplanation> explain(long taskId) {
        @SuppressWarnings("ArrayRecordComponent")
        record Row(String topic, boolean ready, Reason reason) {}
        List<Row> rows = list(db.sql(EXPLAIN).set("task", taskId).set("most", MOST_AHEAD), rs ->
            new Row(rs.getString("topic"), rs.getBoolean("ready"), reason(rs))); // NOTHING is always there, as the last cause
        if (rows.isEmpty()) {
            return find(taskId).map(task -> new TaskExplanation(taskId, task.topic(), List.of(finished(task))));
        }
        String topic = rows.getFirst().topic;
        List<Reason> reasons = new ArrayList<>(rows.stream().map(Row::reason).sorted(Comparator.comparing(Reason::cause)).toList());
        Reason nothing = reasons.removeLast();
        if (rows.getFirst().ready) {
            addReasonsOnThisNode(topic, reasons);
        }
        return Optional.of(new TaskExplanation(taskId, topic, reasons.isEmpty() ? List.of(nothing) : reasons));
    }

    private void addReasonsOnThisNode(String topic, List<Reason> reasons) {
        TopicWorker<?> worker = engine.workers.values().stream().filter(w -> w.topic.equals(topic)).findFirst().orElse(null);
        if (worker == null) {
            if (reasons.stream().noneMatch(r -> r.cause() == Cause.NO_NODE || r.cause() == Cause.NO_HANDLER)) {
                InternalTopic<?> registered = engine.topics.get(topic);
                String here = !engine.config.processingEnabled() ? "This node is producer-only"
                    : registered != null && registered.hasWorker() ? "This node's includeTopics and excludeTopics leave the topic out"
                    : "This node has no handler for the topic";
                reasons.add(new Reason(Cause.NOT_HANDLED_HERE, here + ", and other nodes run its tasks. Ask one of them whether a rate "
                    + "limit or its concurrency holds it back", null, null));
            }
            return;
        }
        worker.gatedUntil().ifPresent(until -> reasons.add(new Reason(Cause.GATE,
            "A claim gate, such as a rate limit, holds back the topic on this node, which looks again at " + until, null, until)));
        if (worker.isFull()) {
            reasons.add(new Reason(Cause.NODE_BUSY, worker.concurrency() == 0
                ? "The topic's limit for the whole cluster is lower than the number of nodes that run it, and leaves none for this node"
                : "This node runs as many tasks of the topic as its concurrency allows: " + worker.inFlight.get(), null, null));
        }
    }

    private static Reason reason(ResultSet rs) throws SQLException {
        Cause cause = Cause.valueOf(rs.getString("cause"));
        Long task = Db.id(rs, "task");
        Instant at = Db.instant(rs, "at");
        long number = rs.getLong("number");
        String node = rs.getString("node");
        String detail = rs.getString("detail");
        String because = detail != null ? ": " + detail : "";
        String other = "Task " + task + " of the same key ";
        String message = switch (cause) {
            case RUNNING -> "Node " + node + " runs it, attempt " + number;
            case NODE_LOST -> "Node " + (node != null ? node : "that is gone") + " had it and stopped, so another node takes it over";
            case SUSPENDED -> "It is suspended" + because;
            case TOPIC_PAUSED -> "The topic is paused" + (node != null ? " by " + node : "") + because;
            case NO_NODE -> "No node that runs tasks is running";
            case NO_HANDLER -> "No running node handles the topic. If its handler was renamed, give it the old name as an alias. If "
                + "the nodes that have it are told which topics to run, with includeTopics or excludeTopics, none of them runs this one";
            case SCHEDULED -> number > 0 ? "It has failed " + number + (number == 1 ? " time" : " times") + ", and is tried again at " + at
                : "It is due at " + at;
            case KEY_RUNNING -> other + "runs on node " + node;
            case KEY_RETRYING -> other + "comes first, and is tried again at " + at;
            case KEY_SUSPENDED -> other + "is suspended, which blocks the key" + because;
            case KEY_DEAD_LETTER -> other + "is a dead letter, which blocks the key until it is revived or discarded";
            case KEY_LIMIT -> "As many tasks of the same key run as maxConcurrencyPerKey allows: " + number;
            case KEY_QUEUE -> ahead(number) + " of the same key ahead of it, from task " + task + " on";
            case QUEUE -> ahead(number) + " of the topic ahead of it";
            case NOTHING -> "Nothing holds it back, so a node is about to take it";
            case FINISHED, NOT_HANDLED_HERE, GATE, NODE_BUSY -> throw new IllegalStateException(cause + " is not from the database");
        };
        return new Reason(cause, message, task, cause == Cause.RUNNING || cause == Cause.KEY_RUNNING ? null : at);
    }

    private static String ahead(long tasks) {
        return tasks >= MOST_AHEAD ? "There are " + MOST_AHEAD + " tasks or more" : tasks == 1 ? "There is 1 task" : "There are " + tasks + " tasks";
    }

    private static Reason finished(TaskSummary task) {
        String error = task.lastError() != null ? ": " + task.lastError() : "";
        return new Reason(Cause.FINISHED, task.state().equals("dead_letter")
            ? "It failed for good at " + task.completedAt() + " and is a dead letter" + error
            : "It finished at " + task.completedAt() + " with the outcome " + task.state() + error, null, task.completedAt());
    }

    @Override
    public List<TaskSummary> searchByIdentifier(String identifier, int limit) {
        return list(db.sql(SEARCH).set("identifier", Objects.requireNonNull(identifier, "identifier"))
            .set("limit", checkLimit(limit)), EngineAdmin::summary);
    }

    @Override
    public List<TaskSummary> lineage(long taskId, int limit) {
        checkLimit(limit);
        return find(taskId).map(task -> lineageOf(task.rootId() != null ? task.rootId() : taskId, limit)).orElse(List.of());
    }

    List<TaskSummary> lineageOf(long rootId, int limit) {
        return list(db.sql(LINEAGE).set("task", rootId).set("limit", limit), EngineAdmin::summary);
    }

    @Override
    public long count(SelectorScope scope, Selector selector) {
        return list(AdminTarget.of(scope, selector).bind(db.sql(sql(COUNT, scope))).set("limit", null), rs -> rs.getLong(1)).getFirst();
    }

    @Override
    public List<TaskSummary> query(SelectorScope scope, Selector selector, boolean descending) {
        return list(AdminTarget.of(scope, selector).bind(db.sql(sql(descending ? LIST_NEWEST_FIRST : LIST, scope))),
            EngineAdmin::summary);
    }

    private static Sql sql(Map<SelectorScope, Sql> byScope, SelectorScope scope) {
        return Objects.requireNonNull(byScope.get(scope));
    }

    @Override
    public List<AttemptError> attemptErrors(long taskId) {
        return list(db.sql(ATTEMPT_ERRORS).set("task", taskId), rs -> new AttemptError(rs.getInt("attempt"),
            Db.time(rs, "failed_at"), rs.getString("node"), AttemptKind.fromCode(rs.getShort("kind")), rs.getString("error"),
            rs.getString("trace"), AttemptLog.decode(rs.getString("logs"))));
    }

    @Override
    public Optional<ReproBundle> exportRepro(long taskId, ReproOptions options) {
        Objects.requireNonNull(options, "options");
        @SuppressWarnings("ArrayRecordComponent")
        record Row(
            long taskId, String topic, String identifier, String state, @Nullable Integer priority,
            int claims, int failures, Instant createdAt, @Nullable Instant runAt, @Nullable Instant expiresAt,
            @Nullable Instant completedAt, @Nullable Long parentId, @Nullable Long rootId, @Nullable Long batchId,
            @Nullable String lastError, String contentType, byte @Nullable [] payload,
            Map<String, String> headers, Map<String, String> systemMeta
        ) {}
        Optional<Row> found = first(list(db.sql(REPRO_TASK).set("task", taskId), rs -> {
            int rawPrio = rs.getInt("priority");
            Integer priority = rs.wasNull() ? null : rawPrio;
            String ct = rs.getString("content_type");
            return new Row(
                rs.getLong("task_id"), rs.getString("topic"), rs.getString("identifier"), rs.getString("state"),
                priority, rs.getInt("claims"), rs.getInt("failures"), Db.time(rs, "created_at"),
                Db.instant(rs, "run_at"), Db.instant(rs, "expires_at"), Db.instant(rs, "completed_at"),
                Db.id(rs, "parent_id"), Db.id(rs, "root_id"), Db.id(rs, "batch_id"), rs.getString("last_error"),
                ct == null ? "bin" : ct, rs.getBytes("payload"),
                HeadersJson.decode(rs.getString("headers_json")), HeadersJson.decode(rs.getString("system_meta_json"))
            );
        }));
        if (found.isEmpty()) {
            return Optional.empty();
        }
        Row row = found.get();
        Instant now = engine.now();
        List<AttemptError> stored = attemptErrors(taskId);
        List<TaskSummary> lineage = options.includeLineage() && options.lineageLimit() > 0
            ? lineageOf(row.rootId() != null ? row.rootId() : taskId, options.lineageLimit())
            : List.of();
        List<String> redactedPaths = new ArrayList<>();
        List<AttemptError> attempts = new ArrayList<>();
        for (AttemptError attempt : stored) {
            String path = "$.task.attemptErrors[" + attempts.size() + "].logs";
            List<LogLine> logs = new ArrayList<>();
            for (LogLine line : attempt.logs()) {
                logs.add(new LogLine(line.at(), line.level(), line.logger(), options.redactor().redactLogMessage(
                    path + "[" + logs.size() + "].message", line.message(), redactedPaths)));
            }
            attempts.add(new AttemptError(attempt.attempt(), attempt.failedAt(), attempt.node(), attempt.kind(), attempt.error(),
                attempt.trace(), logs));
        }
        Map<String, String> redactedHeaders = options.redactor().redactHeaders("$.task.headers", row.headers(), redactedPaths);
        ReproBundle.StoredValue payload = row.payload() == null
            ? null
            : ReproBundle.StoredValue.fromBytes(null, row.contentType(), row.payload(), "$.task.payload", options, redactedPaths);
        List<TaskSummary> scrubbedLineage = lineage.stream()
            .map(s -> new TaskSummary(
                s.taskId(), s.topic(), s.identifier(), s.state(), s.claims(), s.failures(),
                s.parentId(), s.rootId(), s.createdAt(), s.completedAt(), s.lastError(),
                options.redactor().redactHeaders("$.task.lineage[" + s.taskId() + "].headers", s.headers(), redactedPaths),
                s.discardReason(), s.discardedBy()))
            .toList();
        ReproBundle.TaskData taskData = new ReproBundle.TaskData(
            row.taskId(), row.topic(), row.identifier(), row.state(), row.priority(),
            row.claims(), row.failures(), row.createdAt(), row.runAt(), row.expiresAt(), row.completedAt(),
            row.parentId(), row.rootId(), row.batchId(), row.lastError(),
            payload, redactedHeaders, OnceResults.hide(row.systemMeta()), attempts, scrubbedLineage
        );
        return Optional.of(new ReproBundle(
            ReproBundle.CURRENT_VERSION, ReproBundle.Kind.TASK, Instant.now(), now,
            new ReproBundle.RedactionInfo(options.redactor().profile(), redactedPaths), taskData, null
        ));
    }

    @Override
    public Optional<Long> resolveTaskId(Instant timestamp, boolean preceding) {
        return first(list(db.sql(preceding ? TASK_BEFORE : TASK_AFTER).set("at", Objects.requireNonNull(timestamp, "timestamp")),
            rs -> rs.getLong(1)));
    }

    private List<TopicQueueSnapshot> snapshots(@Nullable String topic) {
        return list(db.sql(SNAPSHOTS).set("topic", topic), rs -> new TopicQueueSnapshot(rs.getString("name"), rs.getLong("ready"),
            rs.getLong("active"), rs.getLong("scheduled"), rs.getLong("dead_letter"), rs.getLong("failing"),
            Db.instant(rs, "oldest_ready_at"), Db.instant(rs, "oldest_failing_at"), Db.time(rs, "taken_at"), rs.getLong("suspended")));
    }

    // ---- topics ----

    private Optional<DeletedTopic> deleteTopic(String topic) {
        if (engine.topics.containsKey(topic)) {
            throw new TopicInUseException("Topic '" + topic + "' is registered on this node;"
                + " remove it from every node's configuration before deleting it");
        }
        // The first piece goes with the topic: once that is gone, a node that starts deletes what is left, and nobody counts it
        record Deletion(int id, List<Integer> removed) {}
        Deletion deletion = tx.<@Nullable Deletion>tx(conn -> {
            Integer id = deleteTopic(conn, topic);
            return id == null ? null : new Deletion(id, deleteHistory(id).list(conn, rs -> rs.getInt(1)));
        });
        if (deletion == null) {
            return Optional.empty();
        }
        engine.topicIds.remove(topic, deletion.id);
        long deadLetters = 0;
        long outcomes = 0;
        List<Integer> removed = deletion.removed;
        while (true) {
            deadLetters += removed.stream().filter(o -> o == TaskStore.DEAD).count();
            outcomes += removed.stream().filter(o -> o != TaskStore.DEAD && o != 0).count();
            if (removed.size() < CHUNK) {
                return Optional.of(new DeletedTopic(topic, deadLetters, outcomes));
            }
            removed = list(deleteHistory(deletion.id), rs -> rs.getInt(1));
        }
    }

    private Db.Call deleteHistory(int topic) {
        return db.sql(DELETE_HISTORY).set("topic", topic).set("limit", CHUNK);
    }

    private @Nullable Integer deleteTopic(Connection conn, String name) throws SQLException {
        TopicStore.Stored topic = engine.topicStore.lock(conn, name);
        if (topic == null) {
            return null;
        }
        if (!topic.storedName().equals(name)) {
            throw new TopicInUseException("'" + name + "' is an old name of the topic '" + topic.storedName()
                + "'; delete it by that one");
        }
        record InUse(boolean queued, boolean batches, boolean hasSchedules, boolean hasBuckets, @Nullable String handledBy) {}
        InUse use = db.sql(IN_USE).set("topic", topic.id())
            .list(conn, rs -> new InUse(rs.getBoolean(1), rs.getBoolean(2), rs.getBoolean(3), rs.getBoolean(4), rs.getString(5)))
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
            use.hasSchedules ? db.sql(SCHEDULES).set("topic", name).list(conn, rs -> rs.getString(1)) : List.of();
        if (!schedules.isEmpty()) {
            throw new TopicInUseException("Topic '" + name + "' is the target of recurring schedule(s) " + schedules
                + "; delete them before deleting the topic");
        }
        db.sql(DELETE_TOPIC).set("topic", topic.id()).update(conn);
        log.topic(conn, Kind.DELETE_TOPIC, name, null, null);
        if (use.hasBuckets) {
            db.sql(DELETE_BUCKETS).set("topic", name).update(conn);
        }
        return topic.id();
    }

    // ---- rate limits ----

    private static RateLimitOverride rateLimit(ResultSet rs) throws SQLException {
        return new RateLimitOverride(rs.getString("name"), rs.getInt("permits"), Duration.ofMillis(rs.getLong("per_ms")),
            rs.getInt("burst"), Db.time(rs, "updated_at"), rs.getString("updated_by"), rs.getLong("revision"));
    }

    private Optional<RateLimitOverride> rateLimit(String topic) {
        return first(list(db.sql(RATE_LIMITS).set("topic", topic), EngineAdmin::rateLimit));
    }

    private RateLimitOverride setRateLimit(
        String topic, int permits, Duration per, int burst, @Nullable String updatedBy, @Nullable Long expectedRevision
    ) {
        if (permits < 1) {
            throw new IllegalArgumentException("permits must be >= 1");
        }
        if (Objects.requireNonNull(per, "per").compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("per must be >= 1ms");
        }
        if (per.compareTo(RateLimitOverride.MAX_PER) > 0) {
            throw new IllegalArgumentException("per must be at most " + RateLimitOverride.MAX_PER);
        }
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1");
        }
        checkRevision(expectedRevision);
        String by = named(updatedBy);
        Db.Call set = db.sql(SET_RATE_LIMIT).set("topic", topic).set("permits", permits).set("per_ms", per.toMillis())
            .set("burst", burst).set("updated_by", by).set("revision", expectedRevision);
        List<RateLimitOverride> saved = tx.tx(conn -> {
            List<RateLimitOverride> rows = set.list(conn, EngineAdmin::rateLimit);
            if (!rows.isEmpty()) {
                String every = Duration.ofMillis(per.toMillis()).toString().substring(2).toLowerCase(Locale.ROOT);
                log.topic(conn, Kind.SET_RATE_LIMIT, topic, permits + " per " + every + ", burst " + burst, by);
            }
            return rows;
        });
        if (saved.isEmpty()) {
            if (tx.<TopicStore.@Nullable Stored>auto(conn -> engine.topicStore.find(conn, topic)) == null) {
                throw new IllegalArgumentException("Unknown topic: " + topic);
            }
            throw conflict(topic, rateLimit(topic).map(RateLimitOverride::revision).orElse(0L), expectedRevision);
        }
        engine.announceNamed(topic, true);
        return saved.getFirst();
    }

    private boolean clearRateLimit(String topic, @Nullable Long expectedRevision) {
        checkRevision(expectedRevision);
        boolean cleared = changeTopic(Kind.CLEAR_RATE_LIMIT, topic, null, null,
            db.sql(CLEAR_RATE_LIMIT).set("topic", topic).set("revision", expectedRevision));
        if (!cleared) {
            rateLimit(topic).filter(_ -> expectedRevision != null).ifPresent(current -> {
                throw conflict(topic, current.revision(), expectedRevision);
            });
            return false;
        }
        engine.announceNamed(topic, true);
        return true;
    }

    // ---- concurrency ----

    private static ConcurrencyOverride concurrency(ResultSet rs) throws SQLException {
        return new ConcurrencyOverride(rs.getString("name"), rs.getObject("per_node", Integer.class),
            rs.getObject("cluster", Integer.class), Db.time(rs, "updated_at"), rs.getString("updated_by"));
    }

    private ConcurrencyOverride setConcurrency(String topic, @Nullable Integer perNode, @Nullable Integer cluster) {
        if (perNode == null && cluster == null) {
            throw new IllegalArgumentException("Give perNode, cluster or both. To remove what is set, use clearConcurrency()");
        }
        if (perNode != null && (perNode < 1 || perNode > ConcurrencyOverride.MAX_PER_NODE)) {
            throw new IllegalArgumentException("perNode must be from 1 to " + ConcurrencyOverride.MAX_PER_NODE
                + ". To run no tasks at all, pause the topic");
        }
        if (cluster != null && cluster < 1) {
            throw new IllegalArgumentException("cluster must be >= 1. To run no tasks at all, pause the topic");
        }
        String detail = Stream.of(perNode != null ? perNode + " per node" : "", cluster != null ? cluster + " in the cluster" : "")
            .filter(part -> !part.isEmpty()).collect(Collectors.joining(", "));
        Db.Call set = db.sql(SET_CONCURRENCY).set("topic", topic).set("per_node", perNode).set("cluster", cluster)
            .set("updated_by", named(null));
        List<ConcurrencyOverride> saved = tx.tx(conn -> {
            List<ConcurrencyOverride> rows = set.list(conn, EngineAdmin::concurrency);
            if (!rows.isEmpty()) {
                log.topic(conn, Kind.SET_CONCURRENCY, topic, detail, null);
            }
            return rows;
        });
        return first(saved).orElseThrow(() -> new IllegalArgumentException("Unknown topic: " + topic));
    }

    /** Whether {@code change} changed the topic. */
    private boolean changeTopic(Kind kind, String topic, @Nullable String detail, @Nullable String named, Db.Call change) {
        return tx.tx(conn -> {
            boolean changed = change.update(conn) > 0;
            if (changed) {
                log.topic(conn, kind, topic, detail, named);
            }
            return changed;
        });
    }

    private static void checkRevision(@Nullable Long expectedRevision) {
        if (expectedRevision != null && expectedRevision < 0) {
            throw new IllegalArgumentException("expectedRevision must be >= 0");
        }
    }

    private static VardeException conflict(String topic, long revision, @Nullable Long expected) {
        return new RateLimitConflictException(
            "Rate limit for topic '" + topic + "' has revision " + revision + ", expected " + expected);
    }

    /** Some tasks, whose rows are looked up again by every call. */
    private final class Tasks implements TaskAdmin {

        private final Function<SelectorScope, AdminTarget> target;
        private final @Nullable Selector selector;

        Tasks(Function<SelectorScope, AdminTarget> target, @Nullable Selector selector) {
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
            return EngineAdmin.this.revive(dead());
        }

        @Override
        public ReviveResult revive(ReviveOptions options) {
            return EngineAdmin.this.revive(dead(), options);
        }

        @Override
        public int discard(@Nullable String reason, @Nullable String discardedBy) {
            return EngineAdmin.this.discard(dead(), reason, discardedBy);
        }

        @Override
        public int runNow() {
            return EngineAdmin.this.reschedule(queued(), Instant.EPOCH);
        }

        @Override
        public int cancel() {
            return EngineAdmin.this.cancel(queued());
        }

        @Override
        public int reschedule(Instant runAt) {
            return EngineAdmin.this.reschedule(queued(), Objects.requireNonNull(runAt, "runAt"));
        }

        @Override
        public int reprioritize(int priority) {
            AdminTarget tasks = queued();
            if (selector != null) {
                refuseSingular(selector.topic());
            }
            return EngineAdmin.this.reprioritize(tasks, priority);
        }

        @Override
        public int suspend(@Nullable String reason) {
            return EngineAdmin.this.suspend(queued(), reason);
        }

        @Override
        public int resume() {
            return EngineAdmin.this.resume(selector != null ? AdminTarget.of(SelectorScope.QUEUE, selector, true) : queued());
        }
    }

    private void refuseSingular(String name) {
        TopicStore.Stored topic = tx.<TopicStore.@Nullable Stored>auto(conn -> engine.topicStore.find(conn, name));
        if (topic != null && Ordering.SINGULAR.name().equals(topic.settings().get("ordering"))) {
            throw new IllegalArgumentException("reprioritize is not supported on SINGULAR topic '" + name
                + "': per-key order is (priority, task id) and must not change once pushed");
        }
    }

    private final class OneTopic implements TopicAdmin {

        private final String topic;

        OneTopic(String topic) {
            this.topic = topic;
        }

        @Override
        public TopicStats stats() {
            return first(snapshots(topic))
                .map(s -> new TopicStats(s.ready(), s.active(), s.scheduled(), s.deadLetter(), s.suspended()))
                .orElse(new TopicStats(0, 0, 0, 0, 0));
        }

        @Override
        public TaskAdmin tasks(long... taskIds) {
            return byIds(topic, taskIds);
        }

        @Override
        public boolean pause(@Nullable String reason, @Nullable String pausedBy) {
            String why = text(reason);
            String by = named(pausedBy);
            return changeTopic(Kind.PAUSE_TOPIC, topic, why, by, db.sql(PAUSE).set("topic", topic).set("reason", why).set("by", by));
        }

        @Override
        public boolean resume() {
            List<Integer> resumed = tx.tx(conn -> {
                List<Integer> ids = db.sql(RESUME_TOPIC).set("topic", topic).list(conn, rs -> rs.getInt(1));
                if (!ids.isEmpty()) {
                    log.topic(conn, Kind.RESUME_TOPIC, topic, null, null);
                }
                return ids;
            });
            engine.announce(resumed);
            return !resumed.isEmpty();
        }

        @Override
        public List<DeadLetterTask> deadLetters(int limit) {
            return history(topic, List.of(AdminTarget.DEAD), null, null, null, limit, rs -> deadLetter(topic, rs));
        }

        @Override
        public List<DeadLetterTask> deadLetters(long afterTaskId, int limit) {
            return list(db.sql(DEAD_LETTERS_AFTER).set("topic", topic).set("after", afterTaskId).set("limit", checkLimit(limit)),
                rs -> deadLetter(topic, rs));
        }

        @Override
        public List<DeadLetterGroup> deadLetterGroups(int limit) {
            return list(db.sql(DEAD_LETTER_GROUPS).set("topic", topic).set("limit", checkLimit(limit)), rs ->
                new DeadLetterGroup(rs.getString("signature"), rs.getLong("tasks"),
                    Db.time(rs, "oldest_dead_at"), Db.time(rs, "newest_dead_at"),
                    rs.getLong("sample_task_id"), rs.getString("sample_identifier"), rs.getString("sample_error")));
        }

        @Override
        public List<QueuedTask> queuedTasks(@Nullable QueueState state, long afterTaskId, int limit) {
            AdminTarget all = AdminTarget.of(SelectorScope.QUEUE,
                Selector.builder(topic).state(state).afterTaskId(afterTaskId).limit(1).build());
            List<QueuedTask> tasks = list(all.bind(db.sql(sql(LIST, SelectorScope.QUEUE))).set("limit", checkLimit(limit)),
                rs -> new QueuedTask(rs.getLong("id"), topic, rs.getString("identifier"),
                    QueueState.valueOf(rs.getString("state").toUpperCase(Locale.ROOT)), rs.getInt("priority"), rs.getInt("claims"),
                    rs.getInt("failures"), Db.time(rs, "created_at"), Db.time(rs, "run_at"), Db.instant(rs, "expires_at"),
                    rs.getString("node"), Db.instant(rs, "cancel_requested_at"), rs.getString("last_error"), null));
            Map<Long, TaskProgress> progress = progress(tasks.stream()
                .filter(t -> t.state() == QueueState.ACTIVE).map(t -> new Claim(t.taskId(), t.claims())).toList());
            return progress.isEmpty() ? tasks : tasks.stream().map(t -> new QueuedTask(t.taskId(), t.topic(), t.identifier(),
                t.state(), t.priority(), t.claims(), t.failures(), t.createdAt(), t.runAt(), t.expiresAt(), t.nodeName(),
                t.cancelRequestedAt(), t.suspendReason(), progress.get(t.taskId()))).toList();
        }

        @Override
        public List<ActiveTaskInfo> activeTasks(int limit) {
            return queuedTasks(QueueState.ACTIVE, 0, limit).stream().map(t -> new ActiveTaskInfo(t.taskId(), topic,
                t.identifier(), t.claims(), t.failures(), t.nodeName(), t.createdAt(), t.cancelRequestedAt(), t.progress())).toList();
        }

        @Override
        public List<CompletedTask> recentOutcomes(int limit) {
            return outcomes(Instant.EPOCH, engine.now().plus(EngineSupport.MAX_DELAY), null, null, limit);
        }

        @Override
        public List<CompletedTask> outcomes(
            Instant from, Instant to, @Nullable Outcome outcome, @Nullable OutcomeCursor before, int limit
        ) {
            checkWindow(from, to);
            List<Short> outcomes =
                outcome != null ? List.of(outcome.code()) : Arrays.stream(Outcome.values()).map(Outcome::code).toList();
            return history(topic, outcomes, from, to, before, limit, rs -> new CompletedTask(rs.getLong("task_id"), topic,
                rs.getString("identifier"), Outcome.fromCode(rs.getShort("outcome")), rs.getInt("claims"), rs.getInt("failures"),
                Db.time(rs, "created_at"), Db.time(rs, "completed_at"), rs.getString("last_error"),
                rs.getString("discard_reason"), rs.getString("discarded_by")));
        }

        @Override
        public OutcomeCounts outcomeCounts(Instant from, Instant to) {
            return first(counts(topic, from, to)).orElseGet(() -> new OutcomeCounts(topic, from, to, Map.of()));
        }

        @Override
        public List<Long> pushRaw(List<ManualTask> tasks) {
            return EngineAdmin.this.pushRaw(topic, tasks);
        }

        @Override
        public Optional<RateLimitOverride> rateLimit() {
            return EngineAdmin.this.rateLimit(topic);
        }

        @Override
        public RateLimitOverride setRateLimit(
            int permits, Duration per, int burst, @Nullable String updatedBy, @Nullable Long expectedRevision
        ) {
            return EngineAdmin.this.setRateLimit(topic, permits, per, burst, updatedBy, expectedRevision);
        }

        @Override
        public boolean clearRateLimit(@Nullable Long expectedRevision) {
            return EngineAdmin.this.clearRateLimit(topic, expectedRevision);
        }

        @Override
        public Optional<ConcurrencyOverride> concurrency() {
            return first(list(db.sql(CONCURRENCIES).set("topic", topic), EngineAdmin::concurrency));
        }

        @Override
        public ConcurrencyOverride setConcurrency(@Nullable Integer perNode, @Nullable Integer cluster) {
            return EngineAdmin.this.setConcurrency(topic, perNode, cluster);
        }

        @Override
        public boolean clearConcurrency() {
            return changeTopic(Kind.CLEAR_CONCURRENCY, topic, null, null, db.sql(CLEAR_CONCURRENCY).set("topic", topic));
        }

        @Override
        public Optional<DeletedTopic> delete() {
            return deleteTopic(topic);
        }
    }

    private final class AllBatches implements BatchAdmin {

        @Override
        public List<BatchInfo> list(boolean runningOnly, @Nullable Long beforeBatchId, int limit) {
            checkLimit(limit);
            return tx.auto(conn -> engine.batchStore.list(conn, null, runningOnly, beforeBatchId, limit));
        }

        @Override
        public Optional<BatchInfo> get(long batchId) {
            return first(tx.auto(conn -> engine.batchStore.list(conn, batchId, false, null, 1)));
        }

        @Override
        public boolean cancel(long batchId) {
            return new EngineBatches(engine, new CallerTx(engine, null)).cancel(batchId, log);
        }
    }

    private final class Cluster implements ClusterAdmin {

        @Override
        public List<TopicInfo> topics() {
            Set<String> local = engine.processingTopicNames();
            return list(db.sql(TOPICS), rs -> {
                Integer[] days = (Integer[]) rs.getArray("retention").getArray();
                Long reviveMs = Db.id(rs, "revive_ms");
                return new TopicInfo(rs.getString("name"), Ordering.fromCode(rs.getShort("ordering")),
                    new Retention(Duration.ofDays(days[0]), Duration.ofDays(days[4]), Duration.ofDays(days[1]), Duration.ofDays(days[2]),
                        Duration.ofDays(days[3]), days[5] != null ? Duration.ofDays(days[5]) : null),
                    Db.instant(rs, "paused_at"), local.contains(rs.getString("name")), rs.getString("paused_reason"),
                    rs.getString("paused_by"), reviveMs != null ? new DeadLetterAutoRevive(
                        Duration.ofMillis(reviveMs), rs.getObject("max_revives", Integer.class)) : null,
                    LaneBlocking.fromCode(rs.getShort("lane_blocking")));
            });
        }

        @Override
        public List<NodeInfo> nodes() {
            return list(db.sql(NODES).set("limit", MAX_NODES), rs -> new NodeInfo(rs.getLong("id"), rs.getString("name"),
                Db.time(rs, "started_at"), Db.time(rs, "heartbeat_at"), Db.time(rs, "expires_at"), Db.instant(rs, "stopped_at"),
                rs.getBoolean("live"), List.of((String[]) rs.getArray("topics").getArray())));
        }

        @Override
        public List<TopicQueueSnapshot> queueSnapshots() {
            return snapshots(null);
        }

        @Override
        public List<OutcomeCounts> outcomeCounts(Instant from, Instant to) {
            return counts(null, from, to);
        }

        @Override
        public List<RateLimitOverride> rateLimits() {
            return list(db.sql(RATE_LIMITS).set("topic", null), EngineAdmin::rateLimit);
        }

        @Override
        public List<ConcurrencyOverride> concurrencies() {
            return list(db.sql(CONCURRENCIES).set("topic", null), EngineAdmin::concurrency);
        }

        @Override
        public List<IndexStats> indexStats() {
            return list(db.sql(INDEX_STATS), rs ->
                new IndexStats(rs.getString("name"), rs.getLong("size"), rs.getDouble("bloat"), rs.getBoolean("valid")));
        }
    }
}
