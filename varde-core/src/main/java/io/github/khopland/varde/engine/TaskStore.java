package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/** Pushes tasks, claims them and commits how they ended. */
final class TaskStore {

    static final int DEAD = 6;

    static final Sql CLAIM_FIFO = Sql.load("claim/fifo", "ordering", "0");
    static final Sql CLAIM_SINGULAR = Sql.load("claim/singular", "ordering", "1", "after", "", "h", "h");
    static final Sql CLAIM_FAIR = Sql.load("claim/fair", "ordering", "2", "after", "");
    /** The same, but without the tasks that {@link KeyedCursor} leaves out. */
    static final Sql CLAIM_SINGULAR_AFTER = Sql.load("claim/singular", "ordering", "1", "after", "{{> claim/after}}",
        "h", "{{> claim/first_of_key}}");
    static final Sql CLAIM_FAIR_AFTER = Sql.load("claim/fair", "ordering", "2", "after", "{{> claim/after}}");
    private static final Sql OLDEST = Sql.load("claim/oldest");
    static final Sql LANE_CHECK = Sql.load("claim/lane_check");
    static final Sql SAVE_CURSOR = Sql.load("task/save_cursor");
    static final Sql SAVE_ONCE = Sql.load("task/save_once");
    static final Sql COMPLETE = Sql.load("task/complete");
    static final Sql SETTLE = Sql.load("task/settle", "pick", """
        picked AS (
            SELECT d.*, 'epoch'::timestamptz + interval '1 microsecond' * d.created_us AS created_at
            FROM unnest(:ids::bigint[], :nodes::bigint[], :claims::int[], :created::bigint[], :kinds::smallint[], :details::text[],
                        :stored::text[], :signatures::text[], :delays::bigint[])
                AS d(task_id, node_id, claims, created_us, kind, detail, stored, signature, delay_us))""");
    private static final Sql SETTLE_DEAD_NODES = Sql.load("task/settle", "pick", """
        dead AS (UPDATE varde.node n SET stopped_at = :clock WHERE n.stopped_at IS NULL AND n.expires_at < :clock RETURNING n.id),
        picked AS (SELECT q.task_id, q.node_id, q.claims, q.created_at, -4 AS kind, NULL::text AS detail, NULL::text AS stored,
            NULL::text AS signature, 0::bigint AS delay_us FROM varde.run_queue q
            WHERE (SELECT count(*) > 0 FROM dead) AND q.node_id = ANY (ARRAY(SELECT d.id FROM dead d)))""");
    private static final Sql JIT_OFF = Sql.load("housekeeping/jit_off");
    private static final Sql SETTLE_NODELESS = Sql.load("task/settle", "pick", """
        picked AS (SELECT q.task_id, q.node_id, q.claims, q.created_at, CASE WHEN q.node_id = :node::bigint THEN -5 ELSE -4 END AS kind,
            NULL::text AS detail, NULL::text AS stored, NULL::text AS signature, 0::bigint AS delay_us FROM varde.run_queue q
            WHERE q.node_id IS NOT NULL
              AND (:node::bigint >= 0 OR EXISTS (SELECT 1 FROM varde.node n WHERE n.stopped_at > :clock - interval '10 minutes'))
              AND NOT EXISTS (SELECT 1 FROM varde.node n WHERE n.id = q.node_id AND n.stopped_at IS NULL))""");

    static final Sql PUSH = push("false", "");
    static final Sql PUSH_COALESCE = push("true", """
        ORDER BY v.identifier
        ON CONFLICT (topic_id, identifier) WHERE coalescable AND stage <> 3 DO UPDATE
        SET priority = GREATEST(q.priority, EXCLUDED.priority), run_at = LEAST(q.run_at, EXCLUDED.run_at),
            stage = CASE WHEN q.stage = 0 OR EXCLUDED.stage = 0 OR q.run_at <= :now THEN 0 ELSE 2 END,
            expires_at = EXCLUDED.expires_at, content_type = EXCLUDED.content_type, payload = EXCLUDED.payload,
            headers = EXCLUDED.headers, system_meta = EXCLUDED.system_meta, lane_key = EXCLUDED.lane_key,
            parent_id = COALESCE(EXCLUDED.parent_id, q.parent_id), root_id = COALESCE(EXCLUDED.root_id, q.root_id)""");
    static final Sql PUSH_REPLACE = push("false", "AND t.replaceable");
    static final Sql PUSH_DEDUP = Sql.load("task/push", "before", "WITH pushed AS (", "coalescable", "false",
        "conflict", "ORDER BY v.dedup_key ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING RETURNING q.task_id",
        "after", ") SELECT set_config('varde.pushed', COALESCE(array_agg(p.task_id), '{}')::text, true) FROM pushed p");
    private static final Sql DEDUP_RESOLVE = Sql.load("task/push_dedup_resolve");
    private static final Sql BATCH_JOIN = Sql.load("batch/join");
    private static final Sql CLEAR_DEAD_LETTERS = Sql.load("task/clear_dead_letters");
    private static final Sql SUPERSEDE = supersede("0, 2, 3");
    private static final Sql SUPERSEDE_WAITING = supersede("0, 2");
    static final Sql CANCEL_PENDING = cancelPending("");
    static final Sql CANCEL_PENDING_REPLACEABLE = cancelPending(" AND q.replaceable");
    static final Sql EXPIRE = finish("3", "q.expires_at IS NOT NULL AND q.stage IN (0, 2) AND q.expires_at <= :now",
        "q.expires_at", "SKIP LOCKED");

    /** By id, but without reading the whole primary key for it, which Postgres would rather do than sort. */
    static final String BY_ID = "q.task_id + 0";

    private static Sql push(String coalescable, String conflict) {
        return Sql.load("task/push", "before", "", "coalescable", coalescable, "conflict", conflict,
            "after", "RETURNING q.task_id, q.identifier, q.xmax = 0 AS inserted");
    }

    private static Sql cancelPending(String filter) {
        return finish("2", "q.topic_id = :topic::int AND q.identifier = :identifier::text AND q.claims = 0 "
            + "AND q.stage IN (0, 2)" + filter, BY_ID, "");
    }

    /** Finds the tasks of one identifier at a time. With an array of them, Postgres could read all tasks of the topic. */
    private static Sql supersede(String stages) {
        return finish("2", "q.stage IN (" + stages + ") AND q.task_id = ANY (ARRAY({{> task/replaceable}}))", BY_ID, "");
    }

    /** Finishes tasks that match {@code where} and do not run with {@code outcome}. */
    static Sql finish(String outcome, String where, String order, String wait) {
        return Sql.load("task/finish", "outcome", outcome, "where", where, "order", order, "wait", wait);
    }

    private final Db db;

    TaskStore(Db db) {
        this.db = db;
    }

    /** Tasks changed, and the topics whose workers may have something to do now. */
    record Effect(int tasks, Set<Integer> topics, List<Long> readyBatches) {
        static final Effect NONE = new Effect(0, Set.of(), List.of());

        /** Sums rows of {@code topic_id, tasks, ready_batches}. */
        static Effect of(List<Effect> rows) {
            Set<Integer> topics = new LinkedHashSet<>();
            rows.stream().filter(r -> r.tasks > 0).forEach(r -> topics.addAll(r.topics));
            return rows.isEmpty() ? NONE
                : new Effect(rows.stream().mapToInt(Effect::tasks).sum(), topics, rows.getFirst().readyBatches);
        }

        static Effect read(ResultSet rs) throws SQLException {
            return new Effect(rs.getInt("tasks"), Set.of(rs.getInt("topic_id")), Db.ids(rs, "ready_batches"));
        }
    }

    // ---- push ----

    /** The topic id is not in the database (any more). */
    static final class MissingTopicException extends SQLException {
        private static final long serialVersionUID = 1L;

        MissingTopicException(int topicId) {
            super("Topic " + topicId + " does not exist");
        }
    }

    /** Pushes that one statement can write. */
    private record Kind(Insertion insertion, boolean dedup, @Nullable Long batchId, boolean batchMember) {
        static Kind of(EncodedPush push) {
            return new Kind(push.insertion(), push.dedupKey() != null, push.batchId(), push.batchMember());
        }

        boolean replaces() {
            return insertion == Insertion.REPLACE || insertion == Insertion.REPLACE_WAITING;
        }

        /** What makes two pushes of this kind the same task. */
        Object key(EncodedPush push, int index) {
            return dedup ? Objects.requireNonNull(push.dedupKey()) : insertion == Insertion.APPEND ? index : push.identifier();
        }

        EncodedPush merge(EncodedPush first, EncodedPush next) {
            return dedup ? first : insertion == Insertion.COALESCE ? first.coalesce(next) : next;
        }

        PushResult.Status status(boolean inserted, boolean first) {
            if (inserted && (first || (!dedup && insertion != Insertion.COALESCE))) {
                return PushResult.Status.ENQUEUED;
            }
            return dedup ? PushResult.Status.DEDUPLICATED : PushResult.Status.COALESCED;
        }
    }

    /** Whether {@link #push} writes {@code items} in one round trip, which is one transaction in auto-commit mode. */
    static boolean isSingleStatement(List<EncodedPush> items) {
        return groups(items).size() == 1;
    }

    /** Splits a push into statements. A later push of the same identifier or dedup key stays behind an earlier one. */
    private static List<Map.Entry<Kind, List<Integer>>> groups(List<EncodedPush> items) {
        List<Map.Entry<Kind, List<Integer>>> out = new ArrayList<>();
        Map<Kind, List<Integer>> current = new LinkedHashMap<>();
        Map<String, Kind> seen = new HashMap<>();
        for (int i = 0; i < items.size(); i++) {
            EncodedPush item = items.get(i);
            Kind kind = Kind.of(item);
            if (!kind.equals(seen.getOrDefault("i" + item.identifier(), kind))
                    || (kind.dedup && !kind.equals(seen.getOrDefault("d" + item.dedupKey(), kind)))) {
                out.addAll(current.entrySet());
                current = new LinkedHashMap<>();
                seen.clear();
            }
            seen.put("i" + item.identifier(), kind);
            if (kind.dedup) {
                seen.put("d" + item.dedupKey(), kind);
            }
            current.computeIfAbsent(kind, _ -> new ArrayList<>()).add(i);
        }
        out.addAll(current.entrySet());
        return out;
    }

    private record Pushed(long taskId, String key, boolean inserted) {}

    /**
     * Pushes tasks to one topic. Adds the batches that became ready, because a push replaced their last pending member,
     * to {@code readyBatches}.
     */
    List<PushResult> push(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit, Collection<Long> readyBatches
    ) throws SQLException {
        PushResult[] results = new PushResult[items.size()];
        boolean wrote = false;
        for (Map.Entry<Kind, List<Integer>> group : groups(items)) {
            try {
                pushGroup(conn, topicId, group.getKey(), items, group.getValue(), synchronousCommit, readyBatches, results);
            } catch (MissingTopicException e) {
                throw wrote ? new SQLException("Topic " + topicId + " was deleted while pushing to it", e) : e;
            }
            wrote = true;
        }
        return Arrays.asList(results);
    }

    private void pushGroup(
        Connection conn, int topicId, Kind kind, List<EncodedPush> items, List<Integer> indexes,
        boolean synchronousCommit, Collection<Long> readyBatches, PushResult[] results
    ) throws SQLException {
        Map<Object, EncodedPush> merged = new LinkedHashMap<>();
        for (int i : indexes) {
            merged.merge(kind.key(items.get(i), i), items.get(i), kind::merge);
        }
        List<EncodedPush> rows = List.copyOf(merged.values());
        List<Db.Call> calls = new ArrayList<>();
        if (!synchronousCommit) {
            calls.add(db.asyncCommit());
        }
        if (kind.insertion == Insertion.REPLACE) {
            calls.add(db.sql(CLEAR_DEAD_LETTERS).set("topic", topicId).column("identifiers", rows, EncodedPush::identifier));
        }
        if (kind.batchId != null) {
            calls.add(db.sql(BATCH_JOIN).set("tasks", rows.size()).set("batch", kind.batchId)
                .set("batch_member", kind.batchMember).set("topic", topicId));
        }
        int skip = calls.size();
        if (kind.replaces()) {
            calls.add(db.sql(kind.insertion == Insertion.REPLACE ? SUPERSEDE : SUPERSEDE_WAITING).set("topic", topicId)
                .column("identifiers", rows, EncodedPush::identifier).set("limit", null));
        }
        Sql sql = kind.dedup ? PUSH_DEDUP : kind.replaces() ? PUSH_REPLACE
            : kind.insertion == Insertion.COALESCE ? PUSH_COALESCE : PUSH;
        calls.add(insert(sql, topicId, kind, rows));
        if (kind.dedup) {
            calls.add(db.sql(DEDUP_RESOLVE).set("topic", topicId).column("dedup_keys", rows, EncodedPush::dedupKey)
                .column("window_keys", rows, e -> e.dedupWindowMicros() != null ? e.dedupKey() : null));
        }
        List<Pushed> pushed;
        try (Db.Results rs = db.run(conn, calls)) {
            for (int i = 0; i < skip; i++) {
                rs.skip();
            }
            if (kind.replaces()) {
                readyBatches.addAll(Effect.of(rs.list(Effect::read)).readyBatches);
            }
            if (kind.dedup) {
                rs.skip();
            }
            String key = kind.dedup ? "dedup_key" : "identifier";
            pushed = rs.list(r -> new Pushed(r.getLong("task_id"), r.getString(key), r.getBoolean("inserted")));
        }
        if (pushed.isEmpty() || (kind.dedup && pushed.stream().allMatch(p -> p.taskId == 0L))) {
            throw refused(conn, topicId, kind);
        }
        if (kind.insertion == Insertion.APPEND && !kind.dedup) {
            for (int i = 0; i < pushed.size(); i++) {
                results[indexes.get(i)] = new PushResult(pushed.get(i).taskId, PushResult.Status.ENQUEUED);
            }
            return;
        }
        Map<Object, Pushed> byKey = new HashMap<>();
        pushed.forEach(p -> byKey.put(p.key, p));
        for (int i : indexes) {
            Object key = kind.key(items.get(i), i);
            Pushed p = Objects.requireNonNull(byKey.get(key));
            results[i] = new PushResult(p.taskId, kind.status(p.inserted, merged.remove(key) != null));
        }
    }

    private Db.Call insert(Sql sql, int topicId, Kind kind, List<EncodedPush> rows) {
        return db.sql(sql).set("topic", topicId).set("batch", kind.batchId).set("batch_member", kind.batchMember)
            .column("identifiers", rows, EncodedPush::identifier).column("content_types", rows, EncodedPush::contentType)
            .column("payloads", rows, EncodedPush::payload).column("headers", rows, EncodedPush::headersJson)
            .column("system_metas", rows, EncodedPush::systemMetaJson)
            .column("priorities", rows, e -> e.priority() != 0 ? e.priority() : null)
            .column("run_ats", rows, EncodedPush::runAt).column("delays", rows, EncodedPush::delayMicros)
            .column("ttls", rows, EncodedPush::ttlMicros).column("parent_ids", rows, EncodedPush::parentId)
            .column("root_ids", rows, EncodedPush::rootId).column("dedup_keys", rows, EncodedPush::dedupKey)
            .column("windows", rows, EncodedPush::dedupWindowMicros)
            .column("suspended", rows, e -> e.suspended() ? true : null)
            .column("suspend_reasons", rows, EncodedPush::suspendReason);
    }

    /** Whether {@link #append} can push {@code items}. */
    static boolean isPlain(List<EncodedPush> items) {
        return items.size() <= PushPath.CHUNK && items.stream().allMatch(
            item -> item.insertion() == Insertion.APPEND && item.dedupKey() == null && item.batchId() == null);
    }

    /** Pushes new tasks with one statement, whose rows are for {@link #appended}. Returns none when the topic is gone. */
    Db.Call append(int topicId, List<EncodedPush> items) {
        return insert(PUSH, topicId, new Kind(Insertion.APPEND, false, null, false), items);
    }

    static List<PushResult> appended(Db.Results rs) throws SQLException {
        return rs.list(row -> new PushResult(row.getLong("task_id"), PushResult.Status.ENQUEUED));
    }

    /** Why a push inserted nothing. */
    private static SQLException refused(Connection conn, int topicId, Kind kind) throws SQLException {
        boolean topicExists;
        Short batchState = null;
        try (var ps = conn.prepareStatement("SELECT b.state FROM varde.topic t "
                + "LEFT JOIN varde.task_batch b ON b.batch_id = ? WHERE t.id = ?")) {
            ps.setLong(1, kind.batchId != null ? kind.batchId : 0L);
            ps.setInt(2, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                topicExists = rs.next();
                if (topicExists && rs.getObject(1) != null) {
                    batchState = rs.getShort(1);
                }
            }
        }
        if (!topicExists || kind.dedup) {
            return new MissingTopicException(topicId);
        }
        if (kind.batchId == null) {
            throw new IllegalArgumentException(kind.insertion + " pushes need a topic declared with "
                + "TopicOptions.builder().replaceable(true)");
        }
        if (batchState == null) {
            throw new IllegalArgumentException("Batch " + kind.batchId + " does not exist");
        }
        throw new IllegalStateException("Batch " + kind.batchId + " is "
            + BatchInfo.State.fromCode(batchState).name().toLowerCase(Locale.ROOT) + " and takes no new tasks");
    }

    // ---- claim and commit ----

    /** A claim on a task. Every change to a running task has to match all of it, so that it does nothing once the claim is lost. */
    record Held(long taskId, long node, int claims, Instant createdAt) {}

    /** How an attempt ended. {@code kind} is one of the codes in {@code settle.sql}. */
    record Decided(
        Held claim, short kind, @Nullable String detail, @Nullable String stored, @Nullable String signature,
        @Nullable Long delayMicros, boolean lean
    ) {
        Decided(Held claim, int kind, @Nullable String detail, @Nullable Long delayMicros) {
            this(claim, (short) kind, detail, null, null, delayMicros, false);
        }

        Decided(
            Held claim, short kind, @Nullable String detail, @Nullable String trace, @Nullable Long delayMicros, boolean lean
        ) {
            this(claim, kind, detail, trace, null, delayMicros, lean);
        }
    }

    /** What became of the task: its outcome, or 0 when it went back to the queue until {@code runAt}. */
    record Settled(long taskId, int topicId, int outcome, @Nullable Instant runAt, List<Long> readyBatches) {
        static Settled read(ResultSet rs) throws SQLException {
            return new Settled(rs.getLong("task_id"), rs.getInt("topic_id"), rs.getInt("outcome"), Db.instant(rs, "run_at"),
                Db.ids(rs, "ready_batches"));
        }
    }

    /**
     * Asks for the next tasks. {@code cursor} is the last key that the topic's claims visited, on FIFO from {@link FifoCursor}.
     * On other topics, {@link KeyedCursor} says after which task to look, and after which one to look for the oldest, if at all.
     */
    record Claim(
        int topicId, int ordering, boolean laneBlocking, long nodeId, int limit, String cursor, long after, @Nullable Long oldestAfter
    ) {
        Claim(int topicId, int ordering, boolean laneBlocking, long nodeId, int limit, String cursor) {
            this(topicId, ordering, laneBlocking, nodeId, limit, cursor, KeyedCursor.ALL, null);
        }

        Claim from(String cursor, long after, @Nullable Long oldestAfter) {
            return new Claim(topicId, ordering, laneBlocking, nodeId, limit, cursor, after, oldestAfter);
        }

        private Sql sql() {
            return switch (ordering) {
                case 0 -> CLAIM_FIFO;
                case 1 -> after == KeyedCursor.ALL ? CLAIM_SINGULAR : CLAIM_SINGULAR_AFTER;
                default -> after == KeyedCursor.ALL ? CLAIM_FAIR : CLAIM_FAIR_AFTER;
            };
        }

        /**
         * How many keys to look at. On SINGULAR it only bounds a claim that keeps finding busy keys. FAIR takes the keys
         * with the fewest running tasks among twice as many as it needs, and the next claim goes on from there.
         */
        int visit() {
            return ordering == 1 ? 256 : Math.max(16, 2 * limit);
        }
    }

    /**
     * {@code settled} lacks the decisions whose claim this node had lost. {@code wrapped} says that the claim got to the
     * last key, so the next one starts over. {@code tookNanos} is how long Postgres looked for tasks, on topics that are not
     * FIFO, and {@code oldest} the oldest ready one, if the claim asked and there is any.
     */
    record Committed(
        Map<Long, Settled> settled, List<ClaimedRow> claimed, String cursor, boolean wrapped, long tookNanos, @Nullable Long oldest
    ) {}

    /** Commits decisions and claims the next tasks in one round trip, which is one transaction in auto-commit mode. */
    Committed commit(Connection conn, List<Decided> decisions, @Nullable Claim claim, boolean synchronousCommit)
            throws SQLException {
        List<Decided> lean = decisions.stream().filter(Decided::lean)
            .sorted(Comparator.comparingLong((Decided d) -> d.claim.taskId).thenComparingInt(d -> d.claim.claims)).toList();
        List<Decided> others = decisions.stream().filter(d -> !d.lean).toList();
        List<Db.Call> calls = new ArrayList<>();
        if (conn.getAutoCommit()) {
            calls.add(db.planSettings());
        }
        if (!synchronousCommit) {
            calls.add(db.asyncCommit());
        }
        int skip = calls.size();
        if (!lean.isEmpty()) {
            calls.add(claims(COMPLETE, lean.stream().map(Decided::claim).toList()));
        }
        if (!others.isEmpty()) {
            calls.add(claims(SETTLE, others.stream().map(Decided::claim).toList())
                .column("kinds", others, Decided::kind).column("details", others, Decided::detail)
                .column("stored", others, Decided::stored).column("signatures", others, Decided::signature)
                .column("delays", others, Decided::delayMicros));
        }
        boolean laneCheck = false;
        if (claim != null) {
            Db.Call call = db.sql(claim.sql())
                .set("topic", claim.topicId).set("node", claim.nodeId).set("limit", claim.limit).set("cursor", claim.cursor);
            if (claim.ordering != 0) {
                call.set("visit", claim.visit());
            }
            if (claim.after != KeyedCursor.ALL) {
                call.set("after", claim.after);
            }
            calls.add(call);
            laneCheck = claim.ordering == 1 && claim.laneBlocking;
            if (laneCheck) {
                calls.add(db.sql(LANE_CHECK).set("topic", claim.topicId));
            }
            if (claim.oldestAfter != null) {
                calls.add(db.sql(OLDEST).set("topic", claim.topicId).set("after", claim.oldestAfter));
            }
        }
        Map<Long, Settled> settled = new HashMap<>();
        List<ClaimedRow> claimed = new ArrayList<>();
        String cursor = "";
        boolean wrapped = true;
        long tookMicros = 0;
        Long oldest = null;
        try (Db.Results rs = db.run(conn, calls)) {
            for (int i = 0; i < skip; i++) {
                rs.skip();
            }
            if (!lean.isEmpty()) {
                rs.list(r -> r.getLong(1)).forEach(id -> settled.put(id, new Settled(id, 0, 1, null, List.of())));
            }
            if (!others.isEmpty()) {
                rs.list(Settled::read).forEach(s -> settled.put(s.taskId, s));
            }
            if (claim != null && claim.ordering == 0) {
                claimed.addAll(rs.list(row -> readClaimed(row, claim.nodeId)));
            } else if (claim != null) {
                for (KeyedRow row : rs.list(row -> readKeyed(row, claim.nodeId))) {
                    if (row.task != null) {
                        claimed.add(row.task);
                    }
                    wrapped = row.ended && claimed.size() < claim.limit;
                    cursor = wrapped || row.cursor == null ? "" : row.cursor;
                    tookMicros = row.tookMicros;
                }
            }
            if (laneCheck) {
                List<Long> blocked = rs.list(r -> r.getLong(1));
                claimed.removeIf(row -> blocked.contains(row.taskId()));
            }
            if (claim != null && claim.oldestAfter != null) {
                Oldest found = rs.list(r -> new Oldest(Db.id(r, "task_id"), r.getLong("took"))).getFirst();
                oldest = found.taskId;
                tookMicros += found.tookMicros;
            }
        }
        claimed.sort(Comparator.comparingInt((ClaimedRow r) -> -r.priority()).thenComparingLong(ClaimedRow::taskId));
        return new Committed(settled, claimed, cursor, wrapped, tookMicros * 1_000L, oldest);
    }

    /** Returns false if the claim is lost. */
    boolean saveCursor(Connection conn, Held held, String cursor, boolean synchronousCommit) throws SQLException {
        if (!synchronousCommit) {
            db.asyncCommit().list(conn, _ -> true);
        }
        return !db.sql(SAVE_CURSOR).set("task", held.taskId).set("node", held.node).set("claims", held.claims)
            .set("created", held.createdAt).set("cursor", cursor).list(conn, _ -> true).isEmpty();
    }

    /** Returns false if the claim is lost. */
    boolean saveOnce(Connection conn, Held held, String results) throws SQLException {
        return !db.sql(SAVE_ONCE).set("task", held.taskId).set("node", held.node).set("claims", held.claims)
            .set("created", held.createdAt).set("once", results).list(conn, _ -> true).isEmpty();
    }

    private record Oldest(@Nullable Long taskId, long tookMicros) {}

    /** {@code ended}: the claim got to the last key, and none has more tasks that may start. */
    private record KeyedRow(@Nullable ClaimedRow task, @Nullable String cursor, boolean ended, long tookMicros) {}

    private static KeyedRow readKeyed(ResultSet rs, long node) throws SQLException {
        return new KeyedRow(rs.getObject("task_id") != null ? readClaimed(rs, node) : null, rs.getString("cursor"), rs.getBoolean("ended"),
            rs.getLong("took"));
    }

    private static ClaimedRow readClaimed(ResultSet rs, long node) throws SQLException {
        return new ClaimedRow(rs.getLong("task_id"), node, Db.time(rs, "created_at"), rs.getString("identifier"), rs.getInt("claims"),
            rs.getInt("failures"), rs.getShort("priority"), rs.getString("content_type"), rs.getBytes("payload"),
            HeadersJson.decode(rs.getString("headers")), HeadersJson.decode(rs.getString("system_meta")),
            Db.id(rs, "parent_id"), Db.id(rs, "root_id"), Db.id(rs, "batch_id"), rs.getBoolean("lean"));
    }

    /** Puts back, or finishes, what ran on nodes whose lease just ended. */
    Db.Call settleDeadNodes() {
        return db.sql(SETTLE_DEAD_NODES);
    }

    /**
     * Puts back everything that stopped and removed nodes still hold. {@code node} is one that just stopped, 0 for none,
     * or -1 to look only when a node stopped lately, because this reads the whole queue.
     */
    List<Settled> settleNodeless(Connection conn, long node) throws SQLException {
        try (Db.Results rs = db.run(conn, List.of(db.sql(JIT_OFF), db.sql(SETTLE_NODELESS).set("node", node)))) {
            rs.skip();
            return rs.list(Settled::read);
        }
    }

    /** Puts back tasks of this node that it does not know of. */
    List<Settled> settleLost(Connection conn, List<Held> lost) throws SQLException {
        return claims(SETTLE, lost).column("kinds", lost, _ -> (short) -4).set("details", null).set("stored", null)
            .set("signatures", null).column("delays", lost, _ -> 0L).list(conn, Settled::read);
    }

    private Db.Call claims(Sql sql, List<Held> claims) {
        return db.sql(sql).column("ids", claims, Held::taskId).column("nodes", claims, Held::node).column("claims", claims, Held::claims)
            .column("created", claims, claim -> ChronoUnit.MICROS.between(Instant.EPOCH, claim.createdAt));
    }

    /** Cancels the identifier's tasks that never started. Only replaceable topics have an index for this. */
    Effect cancelPending(Connection conn, TopicStore.Stored topic, String identifier) throws SQLException {
        return Effect.of(db.sql(topic.replaceable() ? CANCEL_PENDING_REPLACEABLE : CANCEL_PENDING).set("topic", topic.id())
            .set("identifier", identifier).set("limit", null).list(conn, Effect::read));
    }
}
