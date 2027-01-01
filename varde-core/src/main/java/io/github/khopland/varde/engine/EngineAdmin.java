package io.github.khopland.varde.engine;

import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.AttemptError;
import io.github.khopland.varde.BatchAdmin;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.DecodeCheck;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.ExportOptions;
import io.github.khopland.varde.OutcomeCounts;
import io.github.khopland.varde.OutcomeCursor;
import io.github.khopland.varde.ReplayResult;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** {@link VardeAdmin} for one node. Its writes commit on their own, whatever transaction the caller has open. */
final class EngineAdmin implements VardeAdmin {

    static final Sql DELETE_HISTORY = AdminTopic.DELETE_HISTORY;

    private static final Map<SelectorScope, Sql> COUNT = new EnumMap<>(SelectorScope.class);
    private static final Map<SelectorScope, Sql> LIST = new EnumMap<>(SelectorScope.class);
    private static final Map<SelectorScope, Sql> LIST_NEWEST_FIRST = new EnumMap<>(SelectorScope.class);
    private static final Map<SelectorScope, Sql> PAYLOADS = new EnumMap<>(SelectorScope.class);

    static {
        for (SelectorScope scope : SelectorScope.values()) {
            String table = scope == SelectorScope.QUEUE ? "run_queue" : "task_outcome";
            String where = scope == SelectorScope.QUEUE ? "{{> admin/queued}}"
                : scope == SelectorScope.DEAD_LETTER ? "q.outcome = 6 AND {{> admin/finished}}" : "{{> admin/finished}}";
            COUNT.put(scope, target("admin/count", table, where));
            PAYLOADS.put(scope, target("admin/payloads", table, where));
            LIST.put(scope, target("admin/tasks", table, where, "where", "v.id = ANY (ARRAY({{target}}))", "order", "ASC"));
            LIST_NEWEST_FIRST.put(scope, targetSorted("DESC", "admin/tasks", table, where,
                "where", "v.id = ANY (ARRAY({{target}}))", "order", "DESC"));
        }
    }

    private static final Sql FIND = tasks("v.id = :task::bigint", "ASC");
    private static final Sql LINEAGE = tasks("v.id = :task::bigint OR v.root_id = :task::bigint", "ASC");
    private static final Sql SEARCH = tasks("v.identifier = :identifier::text", "DESC");
    private static final Sql HISTORY = Sql.load("admin/history");
    private static final Sql OUTCOME_COUNTS = Sql.load("admin/outcome_counts");
    private static final Sql SNAPSHOTS = Sql.load("admin/queue_snapshots");
    private static final Sql ATTEMPT_ERRORS = Sql.load("admin/attempt_errors");
    private static final Sql TASK_BEFORE = Sql.load("admin/nearest_task", "side", "<=", "order", "DESC");
    private static final Sql TASK_AFTER = Sql.load("admin/nearest_task", "side", ">=", "order", "ASC");

    /** Loads a statement whose {@code target} slot selects tasks from {@code table}. */
    static Sql target(String file, String table, String where, String... slots) {
        return targetSorted("ASC", file, table, where, slots);
    }

    static Sql targetSorted(String direction, String file, String table, String where, String... slots) {
        List<String> all = new ArrayList<>(List.of(slots));
        all.addAll(List.of("target", "{{> admin/selector}}", "table", table, "where", where, "direction", direction));
        return Sql.load(file, all.toArray(String[]::new));
    }

    private static Sql tasks(String where, String order) {
        return Sql.load("admin/tasks", "where", where, "order", order);
    }

    static Sql listSql(SelectorScope scope) {
        return sql(LIST, scope);
    }

    static Sql payloadsSql(SelectorScope scope) {
        return sql(PAYLOADS, scope);
    }

    private static Sql sql(Map<SelectorScope, Sql> byScope, SelectorScope scope) {
        return Objects.requireNonNull(byScope.get(scope));
    }

    final VardeEngine engine;
    final EngineTx tx;
    final Db db;
    final @Nullable String who;
    final boolean recorded;
    final ActionLog log;
    final AdminTasks taskOps;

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
        this.taskOps = new AdminTasks(this);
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
        return new AdminTopic(this, topic);
    }

    @Override
    public TaskAdmin tasks(long... taskIds) {
        return taskOps.byIds(null, taskIds);
    }

    @Override
    public TaskAdmin tasks(TaskSelector selector) {
        return taskOps.bySelector(selector);
    }

    @Override
    public BatchAdmin batches() {
        return new AllBatches();
    }

    @Override
    public ClusterAdmin cluster() {
        return new AdminCluster(this);
    }

    @Override
    public <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload) {
        return taskOps.reviveWithPayload(topic, taskId, newPayload);
    }

    @Override
    public Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload) {
        return taskOps.reviveWithPayload(taskId, contentType, newPayload);
    }

    @Override
    public List<DecodeCheck> checkDecode(SelectorScope scope, TaskSelector selector) {
        return taskOps.checkDecode(scope, selector);
    }

    @Override
    public Optional<Long> replay(long taskId) {
        return taskOps.replay(taskId);
    }

    @Override
    public Optional<Long> replay(long taskId, Instant completedAt) {
        return taskOps.replay(taskId, completedAt);
    }

    @Override
    public ReplayResult replay(TaskSelector selector) {
        return taskOps.replay(selector);
    }

    @Override
    public Optional<TaskSummary> find(long taskId) {
        return first(list(db.sql(FIND).set("task", taskId).set("limit", 1), EngineAdmin::summary));
    }

    @Override
    public Optional<TaskExport> exportTask(long taskId, ExportOptions options) {
        return new AdminExport(this).export(taskId, options);
    }

    @Override
    public Diagnosis diagnose() {
        return new EngineDiagnosis(engine, EngineDiagnosis.Limits.DEFAULT).diagnose();
    }

    @Override
    public Optional<TaskExplanation> explain(long taskId) {
        return new AdminExplain(this).explain(taskId);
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
    public long count(SelectorScope scope, TaskSelector selector) {
        return list(AdminTarget.of(scope, selector).bind(db.sql(sql(COUNT, scope))).set("limit", null), rs -> rs.getLong(1)).getFirst();
    }

    @Override
    public List<TaskSummary> query(SelectorScope scope, TaskSelector selector, boolean descending) {
        return list(AdminTarget.of(scope, selector).bind(db.sql(sql(descending ? LIST_NEWEST_FIRST : LIST, scope))),
            EngineAdmin::summary);
    }

    @Override
    public List<AttemptError> attemptErrors(long taskId) {
        return list(db.sql(ATTEMPT_ERRORS).set("task", taskId), rs -> AttemptError.builder(
                rs.getInt("attempt"), Db.time(rs, "failed_at"), Codes.attemptKind(rs.getShort("kind")))
            .node(rs.getString("node"))
            .error(rs.getString("error"))
            .trace(rs.getString("trace"))
            .build());
    }

    @Override
    public Optional<Long> resolveTaskId(Instant timestamp, boolean preceding) {
        return first(list(db.sql(preceding ? TASK_BEFORE : TASK_AFTER).set("at", Objects.requireNonNull(timestamp, "timestamp")),
            rs -> rs.getLong(1)));
    }

    // ---- shared helpers ----

    static int checkLimit(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return limit;
    }

    <R> List<R> list(Db.Call call, Db.Row<R> row) {
        return tx.auto(conn -> call.list(conn, row));
    }

    static <R> Optional<R> first(List<R> rows) {
        return rows.stream().findFirst();
    }

    static @Nullable String text(@Nullable String text) {
        return text != null ? EngineSupport.formatText(text) : null;
    }

    /** Who a call says did it, or else who this API is used by. */
    @Nullable String named(@Nullable String name) {
        return text(name != null ? name : who);
    }

    static void checkWindow(Instant from, Instant to) {
        if (Objects.requireNonNull(from, "from").isAfter(Objects.requireNonNull(to, "to"))) {
            throw new IllegalArgumentException("from must not be after to");
        }
    }

    <R> List<R> history(
        String topic, List<Short> outcomes, @Nullable Instant from, @Nullable Instant to, @Nullable OutcomeCursor before,
        int limit, Db.Row<R> row
    ) {
        return list(db.sql(HISTORY).set("topic", topic).set("outcomes", outcomes)
            .set("from", from).set("to", to).set("before_time", before != null ? before.completedAt() : null)
            .set("before_id", before != null ? before.taskId() : null).set("limit", checkLimit(limit)), row);
    }

    List<OutcomeCounts> counts(@Nullable String topic, Instant from, Instant to) {
        checkWindow(from, to);
        Map<String, Map<TaskOutcome, Long>> byTopic = new LinkedHashMap<>();
        list(db.sql(OUTCOME_COUNTS).set("topic", topic).set("from", from).set("to", to), rs ->
            byTopic.computeIfAbsent(rs.getString("name"), _ -> new EnumMap<>(TaskOutcome.class))
                .merge(Codes.outcome(rs.getShort("outcome")), rs.getLong("tasks"), Long::sum));
        return byTopic.entrySet().stream().map(e -> new OutcomeCounts(e.getKey(), from, to, e.getValue())).toList();
    }

    List<TopicQueueSnapshot> snapshots(@Nullable String topic) {
        return list(db.sql(SNAPSHOTS).set("topic", topic), rs -> TopicQueueSnapshot.builder(
                rs.getString("name"), Db.time(rs, "taken_at"))
            .ready(rs.getLong("ready"))
            .active(rs.getLong("active"))
            .scheduled(rs.getLong("scheduled"))
            .deadLetter(rs.getLong("dead_letter"))
            .failing(rs.getLong("failing"))
            .oldestReadyAt(Db.instant(rs, "oldest_ready_at"))
            .oldestFailingAt(Db.instant(rs, "oldest_failing_at"))
            .suspended(rs.getLong("suspended"))
            .build());
    }

    static TaskSummary summary(ResultSet rs) throws SQLException {
        return TaskSummary.builder(rs.getLong("id"), rs.getString("topic"), rs.getString("identifier"),
                rs.getString("state"), Db.time(rs, "created_at"))
            .claims(rs.getInt("claims"))
            .failures(rs.getInt("failures"))
            .parentId(Db.id(rs, "parent_id"))
            .rootId(Db.id(rs, "root_id"))
            .completedAt(Db.instant(rs, "completed_at"))
            .lastError(rs.getString("last_error"))
            .headers(HeadersJson.decode(rs.getString("headers")))
            .discardReason(rs.getString("discard_reason"))
            .discardedBy(rs.getString("discarded_by"))
            .build();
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
        public Optional<BatchInfo> findByKey(String key) {
            EngineBatches.validateKey(key);
            return tx.auto(conn -> engine.batchStore.findActiveByKey(conn, key));
        }

        @Override
        public boolean cancel(long batchId) {
            return new EngineBatches(engine, new CallerTx(engine, null)).cancel(batchId, log);
        }

        @Override
        public boolean cancelByKey(String key) {
            return new EngineBatches(engine, new CallerTx(engine, null)).cancelByKey(key, log);
        }
    }
}
