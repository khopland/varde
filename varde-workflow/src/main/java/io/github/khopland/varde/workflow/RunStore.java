package io.github.khopland.varde.workflow;

import static java.util.stream.Collectors.joining;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.ExtensionStore;
import io.github.khopland.varde.engine.ExtensionStore.Push;
import io.github.khopland.varde.engine.Sql;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Backend.SqlCode;
import io.github.khopland.varde.workflow.RunRow.Waiting;
import io.github.khopland.varde.workflow.Values.Stored;
import io.github.khopland.varde.workflow.WorkflowAdmin.RunInfo;
import io.github.khopland.varde.workflow.WorkflowAdmin.RunQuery;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/** The statements on the table of runs. */
final class RunStore {

    /** SQLState of a write for a run that someone else has changed. */
    static final String FENCE_LOST = "22P02";
    /** SQLState of an insert with a business key that another run has. */
    static final String KEY_TAKEN = "23505";

    static final Sql LOAD = Sql.load(RunStore.class, "load_runs");
    static final Sql WAITING = Sql.load(RunStore.class, "waiting_messages");
    static final Sql REMOVE = Sql.load(RunStore.class, "remove_messages");
    static final Sql UPDATE = Sql.load(RunStore.class, "update_runs");
    static final Sql INSERT_CHILDREN = Sql.load(RunStore.class, "insert_runs", "conflict", "");
    static final Sql INSERT_NEW = Sql.load(RunStore.class, "insert_runs", "conflict", "ON CONFLICT DO NOTHING RETURNING id");
    static final Sql INSERT_FORKED = Sql.load(RunStore.class, "insert_forked_run");
    static final Sql FIND_BY_ID = Sql.load(RunStore.class, "find_runs", "filter", "id = ANY(:ids::uuid[])");
    /** Looks up one key after the other, also when Postgres knows little about the table and would rather read an index whole. */
    static final Sql FIND_BY_KEY = Sql.load(RunStore.class, "find_runs", "filter", """
        id = ANY(ARRAY(SELECT (SELECT r.id FROM varde.workflow_run r
                                WHERE r.workflow_name = k.workflow AND r.business_key = k.key AND r.holds_key)
                         FROM unnest(:workflows::text[], :keys::text[]) AS k (workflow, key)))""");
    private static final Sql RELEASE_KEY = Sql.load(RunStore.class, "release_key");
    private static final Sql CANCEL_CHILDREN = Sql.load(RunStore.class, "children_to_cancel");
    private static final Sql FINISHED = Sql.load(RunStore.class, "finished_runs");
    private static final Sql PRUNE = Sql.load(RunStore.class, "prune_runs");
    private static final Sql NEXT_ACTIVATION = Sql.load(RunStore.class, "next_activation");
    /** The lists of runs that someone asked for, by the filter in their WHERE clause. */
    private static final Map<String, Sql> LISTS = new ConcurrentHashMap<>();

    /** A run without its journal. */
    record Found(RunInfo info, @Nullable Stored output) {}

    record Write(Save save, List<Push> pushes) {}

    private record Start(NewRun run, List<Push> pushes) {}

    /** Asks for a run, and sends it a message at the same time or not. */
    private record Ask(UUID run, List<Push> pushes) {}

    private record Key(String workflow, String key) {}

    /** A waiting message, and the claim on the one that its run handles. */
    private record Received(Waiting message, ExtensionStore.Claim by) {}

    private final ExtensionStore store;
    private final DataSource dataSource;
    private final Flusher<Write, Boolean> saves;
    private final Flusher<Start, Boolean> starts;
    private final Flusher<Ask, @Nullable Found> asks;
    private final Flusher<Key, @Nullable Found> finds;

    RunStore(ExtensionContext context) {
        this(ExtensionStore.of(context), context.dataSource());
    }

    private RunStore(ExtensionStore store, DataSource dataSource) {
        this.store = store;
        this.dataSource = dataSource;
        this.saves = new Flusher<>(store.isJoined(), this::saveAll);
        this.starts = new Flusher<>(store.isJoined(), this::insertAll);
        this.asks = new Flusher<>(store.isJoined(), this::askAll);
        this.finds = new Flusher<>(store.isJoined(), this::findAll);
    }

    RunStore withQueryTimeout(Duration timeout) {
        return new RunStore(store.withQueryTimeout(timeout), dataSource);
    }

    /** Works on a connection of the caller's, or in the transaction that is open on this thread, if any. */
    RunStore join(@Nullable Connection connection) {
        ExtensionStore joined = connection != null ? store.on(connection) : store.joined();
        return joined.isJoined() ? new RunStore(joined, dataSource) : this;
    }

    void committed() {
        store.committed();
    }

    /** Runs a part of what {@code task} does, so that the test kit can tell. */
    void runFor(Task<?> task, Runnable code) {
        store.runFor(task, code);
    }

    static @Nullable String sqlState(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof SQLException e) {
                return e.getSQLState();
            }
        }
        return null;
    }

    /** A version 7 id: it starts with the time, so that new runs are next to each other in the indexes. */
    static UUID newId(Instant now) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return new UUID(firstId(now).getMostSignificantBits() | 0x7000 | random.nextInt(0x1000),
            (random.nextLong() >>> 2) | Long.MIN_VALUE);
    }

    /** The lowest id of runs that were created at this time. */
    static UUID firstId(Instant time) {
        return new UUID(time.toEpochMilli() << 16, 0L);
    }

    List<RunRow> load(List<UUID> ids) {
        return store.list(store.sql(LOAD).set("ids", ids), RunStore::run);
    }

    /** Loads the runs of a workflow with the messages that wait for them. */
    List<RunRow> load(String workflow, List<UUID> ids) {
        return store.write(List.of(store.sql(LOAD).set("ids", ids), store.sql(WAITING)
            .set("topic", WorkflowDefinition.topic(workflow)).set("ids", ids.stream().map(UUID::toString).toList())), List.of(), results -> {
                List<RunRow> runs = results.list(RunStore::run);
                Map<UUID, List<Waiting>> waiting = new HashMap<>();
                results.list(rs -> waiting.computeIfAbsent(UUID.fromString(rs.getString(1)), _ -> new ArrayList<>())
                    .add(new Waiting(rs.getLong(2), Db.time(rs, "created_at"), rs.getBytes(4))));
                runs.forEach(run -> run.waiting = waiting.getOrDefault(run.id, List.of()));
                return runs;
            });
    }

    private static RunRow run(ResultSet rs) throws SQLException {
        RunRow run = new RunRow(uuid(rs, "id"), rs.getString("workflow_name"), rs.getString("business_key"),
            rs.getObject("parent_run_id", UUID.class), rs.getString("parent_workflow"), rs.getInt("version"),
            Db.instant(rs, "starts_at"), new Stored(null, rs.getString("input_type"), rs.getBytes("input")));
        run.headers = ExtensionJdbc.headers(rs.getString("headers"));
        run.revision = rs.getLong("revision");
        run.generation = rs.getInt("generation");
        run.status = RunStatus.of(rs.getInt("status"));
        run.failures = rs.getInt("failures");
        run.cancelRequested = rs.getBoolean("cancel_requested");
        run.cancelReason = rs.getString("cancel_reason");
        run.error = WorkflowError.parse(rs.getString("error"));
        run.parts = new ArrayList<>();
        for (int i = 1; i <= Journal.PARTS && rs.getBytes("part" + i) != null; i++) {
            run.parts.add(rs.getBytes("part" + i));
        }
        run.parts.add(rs.getBytes("journal"));
        return run;
    }

    private static @Nullable String headersJson(Map<String, String> headers) {
        return headers.isEmpty() ? null : ExtensionJdbc.headersJson(headers);
    }

    private static UUID uuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    private static Found found(ResultSet rs) throws SQLException {
        UUID id = uuid(rs, "id");
        RunStatus status = RunStatus.of(rs.getInt("status"));
        Instant updatedAt = Db.time(rs, "updated_at");
        String outputType = rs.getString("output_type");
        return new Found(new RunInfo(id, rs.getString("workflow_name"), rs.getString("business_key"), status,
            rs.getLong("revision"), rs.getInt("generation"), rs.getInt("version"), rs.getObject("parent_run_id", UUID.class),
            rs.getBoolean("cancel_requested"), rs.getString("cancel_reason"), rs.getInt("failures"),
            WorkflowError.parse(rs.getString("error")), Instant.ofEpochMilli(id.getMostSignificantBits() >>> 16), updatedAt,
            status.isTerminal() ? updatedAt : null, Db.instant(rs, "expires_at")),
            outputType == null ? null : new Stored(null, outputType, rs.getBytes("output")));
    }

    @Nullable Found find(UUID id) {
        return asks.write(new Ask(id, List.of()));
    }

    private List<@Nullable Found> askAll(List<Ask> all) {
        return store.write(List.of(store.sql(FIND_BY_ID).set("ids", all.stream().map(Ask::run).distinct().toList())),
            all.stream().flatMap(ask -> ask.pushes().stream()).toList(), results -> {
                Map<UUID, Found> runs = new HashMap<>();
                results.list(rs -> runs.put(uuid(rs, "id"), found(rs)));
                return all.stream().<@Nullable Found>map(ask -> runs.get(ask.run())).toList();
            });
    }

    @Nullable Found find(String workflow, String key) {
        return finds.write(new Key(workflow, key));
    }

    private List<@Nullable Found> findAll(List<Key> all) {
        Map<Key, Found> runs = new HashMap<>();
        store.list(byKey(all), rs -> runs.put(new Key(rs.getString("workflow_name"), rs.getString("business_key")), found(rs)));
        return all.stream().<@Nullable Found>map(runs::get).toList();
    }

    private Db.Call byKey(List<Key> runs) {
        return store.sql(FIND_BY_KEY).column("workflows", runs, Key::workflow).column("keys", runs, Key::key);
    }

    List<UUID> finished(Collection<UUID> ids) {
        return store.list(store.sql(FINISHED).set("ids", ids), rs -> uuid(rs, "id"));
    }

    /** Sends a message, and finds the run that gets it. If it has finished or does not exist, the message does nothing. */
    @Nullable Found send(Message message) {
        return asks.write(new Ask(message.run(), List.of(store.prepare(message.draft()))));
    }

    /** Sends a message with a deduplication key. Returns false if another one with that key is still to be handled. */
    boolean sendOnce(Message message) {
        return store.push(message.draft()).status() == PushResult.Status.ENQUEUED;
    }

    List<RunInfo> list(RunQuery query) {
        return store.list(filtered("find_runs", query, "\n ORDER BY id DESC LIMIT :limit::int OFFSET :offset::int"),
            rs -> found(rs).info());
    }

    /** How many runs match, by workflow and status. */
    Map<String, Map<RunStatus, Long>> count(RunQuery query) {
        Map<String, Map<RunStatus, Long>> counts = new TreeMap<>();
        store.list(filtered("count_runs", query, ""), rs -> counts
            .computeIfAbsent(rs.getString(1), _ -> new EnumMap<>(RunStatus.class)).put(RunStatus.of(rs.getInt(2)), rs.getLong(3)));
        return counts;
    }

    /** Names only the conditions that the query has, so that Postgres can choose an index for them. */
    private Db.Call filtered(String statement, RunQuery query, String tail) {
        List<Short> open = query.statuses().stream().filter(RunStatus::isOpen).map(RunStatus::code).toList();
        List<Short> ended = query.statuses().stream().filter(RunStatus::isTerminal).map(RunStatus::code).toList();
        UUID from = query.createdAfter() == null ? null : firstId(query.createdAfter());
        UUID to = query.createdBefore() == null ? null : firstId(query.createdBefore());
        String status = Stream.of(open.isEmpty() ? "" : "outcome IS NULL AND status = ANY(:open::smallint[])",
            ended.isEmpty() ? "" : "outcome = ANY(:ended::smallint[])").filter(s -> !s.isEmpty()).collect(joining(" OR ", "(", ")"));
        String filter = Stream.of(
            query.workflowName() == null ? "" : "workflow_name = :workflow::text",
            query.businessKey() == null ? "" : "business_key = :key::text",
            query.businessKeyPrefix() == null ? "" : "starts_with(business_key, :prefix::text)",
            query.parentRunId() == null ? "" : "parent_run_id = :parent::uuid",
            from == null ? "" : "id >= :min_id::uuid", to == null ? "" : "id < :max_id::uuid",
            query.statuses().isEmpty() ? "true" : status).filter(s -> !s.isEmpty()).collect(joining(" AND ")) + tail;
        return store.sql(LISTS.computeIfAbsent(statement + filter, _ -> Sql.load(RunStore.class, statement, "filter", filter)))
            .set("workflow", query.workflowName()).set("key", query.businessKey()).set("prefix", query.businessKeyPrefix())
            .set("parent", query.parentRunId()).set("min_id", from).set("max_id", to).set("open", open).set("ended", ended)
            .set("limit", query.limit()).set("offset", query.offset());
    }

    /** Inserts a run that gets some messages. Returns false if another run has its key. */
    boolean insert(NewRun run, List<Message> messages) {
        return starts.write(new Start(run, messages.stream().map(message -> store.prepare(message.draft())).toList()));
    }

    private List<Boolean> insertAll(List<Start> all) {
        return store.write(List.of(insert(INSERT_NEW, all.stream().map(Start::run).toList())),
            all.stream().flatMap(start -> start.pushes().stream()).toList(), results -> {
                Set<UUID> inserted = new HashSet<>(results.list(rs -> uuid(rs, "id")));
                return all.stream().map(start -> inserted.contains(start.run().id())).toList();
            });
    }

    private Db.Call insert(Sql sql, List<NewRun> runs) {
        return store.sql(sql).column("ids", runs, NewRun::id).column("workflows", runs, NewRun::workflow)
            .column("keys", runs, NewRun::key).column("key_windows", runs, run -> run.uniqueness().windowMillis())
            .column("parents", runs, NewRun::parent).column("parent_workflows", runs, NewRun::parentWorkflow)
            .column("cancel_with_parent", runs, NewRun::cancelWithParent).column("versions", runs, NewRun::version)
            .column("starts_at", runs, NewRun::startsAt).column("input_types", runs, run -> run.input().contentType())
            .column("inputs", runs, run -> run.input().bytes()).column("created_at", runs, NewRun::createdAt)
            .column("headers", runs, run -> headersJson(run.headers()));
    }

    /** The run that has a business key. Takes the key from one that has finished and whose time with it is over. */
    @Nullable Found holder(String workflow, String key, Instant now) {
        return store.write(List.of(store.sql(RELEASE_KEY).set("workflow", workflow).set("key", key).set("at", now),
            byKey(List.of(new Key(workflow, key)))), List.of(), results -> {
                results.skip();
                List<Found> runs = results.list(RunStore::found);
                return runs.isEmpty() ? null : runs.getFirst();
            });
    }

    void save(Save save) {
        saves.write(prepare(save));
    }

    /** Inserts a forked run with its initial {@code part1} journal chunk, wake-up message, and audit row atomically. */
    void insertForked(
        NewRun run, byte[] part1, List<Message> messages, @Nullable String who, @Nullable String auditDetail
    ) {
        List<Db.Call> calls = new ArrayList<>();
        calls.add(store.sql(INSERT_FORKED)
            .set("id", run.id())
            .set("workflow", run.workflow())
            .set("key", run.key())
            .set("key_window", run.uniqueness().windowMillis())
            .set("version", run.version())
            .set("input_type", run.input().contentType())
            .set("input", run.input().bytes())
            .set("created_at", run.createdAt())
            .set("chunk", part1)
            .set("headers", headersJson(run.headers())));
        Db.Call audit = store.adminActionCall(AdminAction.Kind.FORK_WORKFLOW,
            WorkflowDefinition.topic(run.workflow()), who, auditDetail);
        if (audit != null) {
            calls.add(audit);
        }
        List<Push> pushes = messages.stream().map(m -> store.prepare(m.draft())).toList();
        store.write(calls, pushes, results -> {
            for (int i = 0; i < calls.size(); i++) {
                results.skip();
            }
            return true;
        });
    }

    /** Saves a patched/rewound run with its wake-up message and {@code PATCH_WORKFLOW} audit row atomically. */
    void savePatched(Save save, @Nullable String who, @Nullable String auditDetail) {
        List<Db.Call> calls = new ArrayList<>();
        calls.add(update(List.of(save)));
        Db.Call audit = store.adminActionCall(AdminAction.Kind.PATCH_WORKFLOW,
            WorkflowDefinition.topic(save.run().workflow), who, auditDetail);
        if (audit != null) {
            calls.add(audit);
        }
        List<Push> pushes = Stream.concat(save.messages().stream().map(Message::draft), save.pushes().stream())
            .map(store::prepare).toList();
        store.write(calls, pushes, results -> {
            for (int i = 0; i < calls.size(); i++) {
                results.skip();
            }
            return true;
        });
    }

    Write prepare(Save save) {
        // Another run may have written this one, in a step for several runs, so its own headers go before those of this thread
        return new Write(save, withHeaders(save.run().headers, () ->
            Stream.concat(save.messages().stream().map(Message::draft), save.pushes().stream()).map(store::prepare).toList()));
    }

    Map<String, String> inheritedHeaders(@Nullable RunRow parent) {
        return parent == null ? store.inheritedHeaders() : store.propagatedHeaders(parent.headers);
    }

    <R extends @Nullable Object, X extends Throwable> R withHeaders(
        Map<String, String> headers, ScopedValue.CallableOp<R, X> code
    ) throws X {
        return store.callWithHeaders(headers, code);
    }

    List<Boolean> saveAll(List<Write> writes) {
        List<Save> all = writes.stream().map(Write::save).toList();
        List<NewRun> children = all.stream().flatMap(save -> save.children().stream()).toList();
        List<Db.Call> calls = new ArrayList<>();
        calls.add(update(all));
        if (!children.isEmpty()) {
            calls.add(insert(INSERT_CHILDREN, children));
        }
        List<Received> received = all.stream().flatMap(save -> save.run().claim == null ? Stream.empty()
            : save.received().stream().map(message -> new Received(message, save.run().claim))).toList();
        if (!received.isEmpty()) {
            calls.add(store.heldBy(store.sql(REMOVE).column("tasks", received, r -> r.message.task())
                .column("created", received, r -> r.message.createdAt()), received.stream().map(Received::by).toList()));
        }
        store.write(calls, writes.stream().flatMap(write -> write.pushes().stream()).toList(), results -> {
            for (int i = 0; i < calls.size(); i++) {
                results.skip();
            }
            return true;
        });
        return writes.stream().map(_ -> true).toList();
    }

    private Db.Call update(List<Save> all) {
        return store.sql(UPDATE).column("ids", all, s -> s.run().id).column("revisions", all, s -> s.run().revision)
            .column("generations", all, s -> s.run().generation).column("statuses", all, s -> s.run().status.code())
            .column("outcomes", all, s -> s.run().status.isTerminal() ? s.run().status.code() : null)
            .column("failures", all, s -> s.run().failures).column("updated_at", all, Save::at)
            .column("expires_at", all, Save::expiresAt).column("cancel_requested", all, s -> s.run().cancelRequested)
            .column("cancel_reasons", all, s -> s.run().cancelReason)
            .column("errors", all, s -> s.run().error == null ? null : s.run().error.json())
            .column("input_types", all, part(Save::newInput, Stored::contentType))
            .column("inputs", all, part(Save::newInput, Stored::bytes))
            .column("output_types", all, part(s -> s.run().output, Stored::contentType))
            .column("outputs", all, part(s -> s.run().output, Stored::bytes))
            .column("chunks", all, s -> s.chunk().bytes()).column("parts", all, s -> s.chunk().at())
            .set("expected", all.size());
    }

    private static Function<Save, @Nullable Object> part(
        Function<Save, @Nullable Stored> value, Function<Stored, Object> part
    ) {
        return save -> {
            Stored stored = value.apply(save);
            return stored == null ? null : part.apply(stored);
        };
    }

    <R extends @Nullable Object> R transact(SqlCode<R> code) throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            RunStore joined = join(connection);
            R result = ExtensionJdbc.<R, Exception>inTransactionChecked(connection, conn -> code.run(conn,
                saves -> joined.saveAll(saves.stream().map(this::prepare).toList())));
            joined.committed();
            return result;
        }
    }

    List<Message> cancelChildren(RunRow parent) {
        return store.list(store.sql(CANCEL_CHILDREN).set("id", parent.id),
            rs -> Message.cancel(rs.getString("workflow_name"), uuid(rs, "id"), parent.cancelReason));
    }

    int prune(Instant now, int limit) {
        return store.write(List.of(store.sql(PRUNE).set("at", now).set("limit", limit)), List.of(), Db.Results::count);
    }

    /** When a run, or one of its descendants, gets its next message. {@code later} is when the first one comes that is not due yet, if no worker has any. */
    record NextActivation(@Nullable Instant due, @Nullable Instant later) {}

    NextActivation nextActivation(UUID id) {
        return Objects.requireNonNull(store.one(store.sql(NEXT_ACTIVATION).set("id", id),
            rs -> new NextActivation(Db.instant(rs, "due"), Db.instant(rs, "later"))));
    }
}
