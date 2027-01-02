package io.github.khopland.varde.engine;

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
    private static final int COALESCE_MERGE_MAX_ATTEMPTS = 16;
    private static final int DEDUP_RESOLVE_MAX_ATTEMPTS = 16;

    static final Sql SAVE_CURSOR = Sql.load("task/save_cursor");
    static final Sql SAVE_ONCE = Sql.load("task/save_once");
    static final Sql SIGNAL = Sql.load("task/signal");
    static final Sql COMPLETE = Sql.load("task/complete");
    /** Claims as parameters, which {@link #claims} sets. */
    private static final String CLAIMS = "unnest(:ids::bigint[], :nodes::bigint[], :claims::int[], :created::bigint[]";
    static final Sql SETTLE = Sql.load("task/settle", "lock", "FOR UPDATE", "claim", "", "locked", "", "pick", """
        picked AS (
            SELECT d.*, 'epoch'::timestamptz + interval '1 microsecond' * d.created_us AS created_at
            FROM %s, :kinds::smallint[], :details::text[],
                        :traces::text[], :signatures::text[], :delays::bigint[])
                AS d(task_id, node_id, claims, created_us, kind, detail, trace, signature, delay_us))""".formatted(CLAIMS));
    private static final Sql SETTLE_DEAD_NODES = takeover("""
        dead AS (UPDATE varde.node n SET stopped_at = :clock WHERE n.stopped_at IS NULL AND n.expires_at < :clock RETURNING n.id),
        """, "-4", "(SELECT count(*) > 0 FROM dead) AND q.node_id = ANY (ARRAY(SELECT d.id FROM dead d))");
    private static final Sql JIT_OFF = Sql.load("housekeeping/jit_off");
    private static final Sql SETTLE_NODELESS = takeover("", "CASE WHEN q.node_id = :node::bigint THEN -5 ELSE -4 END", """
        q.node_id IS NOT NULL
              AND (:node::bigint >= 0 OR EXISTS (SELECT 1 FROM varde.node n WHERE n.stopped_at > :clock - interval '10 minutes'))
              AND NOT EXISTS (SELECT 1 FROM varde.node n WHERE n.id = q.node_id AND n.stopped_at IS NULL)""");
    private static final Sql SETTLE_LOST = takeover("", "-4", """
        q.task_id = ANY (:ids::bigint[]) AND (q.task_id, q.node_id, q.claims, q.created_at) IN (
                SELECT d.task_id, d.node_id, d.claims, 'epoch'::timestamptz + interval '1 microsecond' * d.created_us
                FROM %s) AS d(task_id, node_id, claims, created_us))""".formatted(CLAIMS));

    static final Sql PUSH = push("false", "");
    static final Sql PUSH_COALESCE = push("true", """
        ORDER BY v.identifier
        ON CONFLICT (topic_id, identifier) WHERE coalescable AND stage <> 3 DO UPDATE
        SET priority = GREATEST(q.priority, EXCLUDED.priority), run_at = LEAST(q.run_at, EXCLUDED.run_at),
            stage = CASE WHEN q.stage = 0 OR EXCLUDED.stage = 0 OR q.run_at <= :now THEN 0 ELSE 2 END,
            expires_at = EXCLUDED.expires_at, content_type = EXCLUDED.content_type, payload = EXCLUDED.payload,
            headers = EXCLUDED.headers, lane_key = EXCLUDED.lane_key,
            system_meta = CASE WHEN q.system_meta ->> 'signals' IS NULL THEN EXCLUDED.system_meta
                ELSE COALESCE(EXCLUDED.system_meta, '{}') || jsonb_build_object('signals', q.system_meta ->> 'signals') END,
            parent_id = COALESCE(EXCLUDED.parent_id, q.parent_id), root_id = COALESCE(EXCLUDED.root_id, q.root_id)""");
    static final Sql PUSH_DEBOUNCE = Sql.load("task/push_debounce");
    static final Sql PUSH_COALESCE_INSERT = Sql.load("task/push", "before", "", "coalescable", "true",
        "conflict", "ON CONFLICT (topic_id, identifier) WHERE coalescable AND stage <> 3 DO NOTHING",
        "after", "RETURNING q.task_id, q.stage = 0 AS ready, q.run_at");
    static final Sql COALESCE_LOCK = Sql.load("task/coalesce_lock");
    static final Sql COALESCE_UPDATE = Sql.load("task/coalesce_update");
    static final Sql PUSH_REPLACE = push("false", "AND t.replaceable");
    static final Sql PUSH_DEDUP = Sql.load("task/push", "before", "WITH pushed AS (", "coalescable", "false",
        "conflict", "ORDER BY v.dedup_key ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING RETURNING q.task_id",
        "after", ") SELECT set_config('varde.pushed', COALESCE(array_agg(p.task_id), '{}')::text, true) FROM pushed p");
    private static final Sql DEDUP_RESOLVE = Sql.load("task/push_dedup_resolve");
    private static final Sql BATCH_JOIN = Sql.load("batch/join");
    private static final Sql BATCH_UNJOIN = Sql.load("batch/unjoin");
    private static final Sql CLEAR_DEAD_LETTERS = Sql.load("task/clear_dead_letters");
    private static final Sql SUPERSEDE = supersede("0, 2, 3");
    private static final Sql SUPERSEDE_WAITING = supersede("0, 2");
    static final Sql CANCEL_PENDING = cancelPending("");
    static final Sql CANCEL_PENDING_REPLACEABLE = cancelPending(" AND q.replaceable");
    static final Sql EXPIRE = finish("3", "q.expires_at IS NOT NULL AND q.stage IN (0, 2) AND q.expires_at <= :now "
            // A push to the batch locks it until its transaction ends, and nothing else may wait for that
            + "AND (q.batch_id IS NULL OR EXISTS (SELECT 1 FROM varde.task_batch b WHERE b.batch_id = q.batch_id FOR UPDATE SKIP LOCKED))",
        "q.expires_at", "SKIP LOCKED");

    /** Puts back the claims that match {@code where}, and waits for no lock: see {@link Takeover}. */
    private static Sql takeover(String before, String kind, String where) {
        return Sql.load("task/settle", "lock", "{{> task/takeover_lock}}",
            "claim", ", NULL::bigint AS node_id, NULL::int AS claims, NULL::timestamptz AS created_at",
            "locked", "{{> task/settle_locked}}", "pick", before + """
                picked AS (SELECT q.task_id, q.node_id, q.claims, q.created_at, %s AS kind, NULL::text AS detail, NULL::text AS trace,
                    NULL::text AS signature, 0::bigint AS delay_us FROM varde.run_queue q WHERE %s)""".formatted(kind, where));
    }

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
    final ClaimStore claims;

    TaskStore(Db db) {
        this.db = db;
        this.claims = new ClaimStore(db);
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
    private record Kind(
        Insertion insertion, boolean debounce, boolean customMerge, boolean dedup, @Nullable Long batchId, boolean batchMember
    ) {
        static Kind of(EncodedPush push) {
            return new Kind(push.insertion(), push.isDebounce(), push.hasMerger(),
                push.dedupKey() != null, push.batchId(), push.batchMember());
        }

        boolean replaces() {
            return insertion == Insertion.REPLACE || insertion == Insertion.REPLACE_WAITING;
        }

        /** What makes two pushes of this kind the same task. */
        Object key(EncodedPush push, int index) {
            return dedup ? Objects.requireNonNull(push.dedupKey()) : insertion == Insertion.APPEND ? index : push.identifier();
        }

        EncodedPush merge(EncodedPush first, EncodedPush next) {
            return dedup ? first : debounce ? first.debounce(next) : insertion == Insertion.COALESCE ? first.coalesce(next) : next;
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
        List<Map.Entry<Kind, List<Integer>>> groups = groups(items);
        if (groups.size() != 1) {
            return false;
        }
        Kind kind = groups.getFirst().getKey();
        if (kind.customMerge) {
            return false;
        }
        if (kind.dedup) {
            // Multiple distinct dedup keys may retry only the unresolved subset after a concurrent completion,
            // so they need one explicit transaction rather than auto-commit to stay atomic.
            String firstKey = items.getFirst().dedupKey();
            return items.stream().allMatch(item -> Objects.equals(firstKey, item.dedupKey()));
        }
        return true;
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

    /** Wake-up hints returned by debounced pushes whose resulting stage and run_at come from conflict resolution. */
    static final class PushWake {
        boolean ready;
        @Nullable Instant dueAt;

        void record(boolean rowReady, @Nullable Instant rowRunAt) {
            ready |= rowReady;
            if (rowRunAt != null && (dueAt == null || rowRunAt.isBefore(dueAt))) {
                dueAt = rowRunAt;
            }
        }
    }

    private record Pushed(long taskId, String key, boolean inserted, boolean ready, @Nullable Instant runAt) {}

    private record MergedRow(long taskId, boolean ready, @Nullable Instant runAt) {}

    @SuppressWarnings("ArrayRecordComponent")
    private record LockedRow(long taskId, String contentType, byte @Nullable [] payload) {}

    /**
     * Pushes tasks to one topic. Adds the batches that became ready, because a push replaced their last pending member,
     * to {@code readyBatches}.
     */
    List<PushResult> push(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit, Collection<Long> readyBatches
    ) throws SQLException {
        return push(conn, topicId, items, synchronousCommit, readyBatches, null);
    }

    List<PushResult> push(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit, Collection<Long> readyBatches,
        @Nullable PushWake wake
    ) throws SQLException {
        PushResult[] results = new PushResult[items.size()];
        boolean wrote = false;
        for (Map.Entry<Kind, List<Integer>> group : groups(items)) {
            try {
                pushGroup(conn, topicId, group.getKey(), items, group.getValue(), synchronousCommit, readyBatches, wake, results);
            } catch (MissingTopicException e) {
                throw wrote ? new SQLException("Topic " + topicId + " was deleted while pushing to it", e) : e;
            }
            wrote = true;
        }
        return Arrays.asList(results);
    }

    private void pushGroup(
        Connection conn, int topicId, Kind kind, List<EncodedPush> items, List<Integer> indexes,
        boolean synchronousCommit, Collection<Long> readyBatches, @Nullable PushWake wake, PushResult[] results
    ) throws SQLException {
        if (kind.customMerge) {
            pushCoalesceMergeGroup(conn, topicId, kind, items, indexes, synchronousCommit, wake, results);
            return;
        }
        if (kind.dedup) {
            pushDedupGroup(conn, topicId, kind, items, indexes, synchronousCommit, results);
            return;
        }
        Map<Object, EncodedPush> merged = merged(kind, items, indexes);
        List<EncodedPush> rows = List.copyOf(merged.values());
        List<Db.Call> calls = new ArrayList<>();
        if (!synchronousCommit) {
            calls.add(db.asyncCommit());
        }
        if (kind.insertion == Insertion.REPLACE) {
            calls.add(db.sql(CLEAR_DEAD_LETTERS).set("topic", topicId).column("identifiers", rows, EncodedPush::identifier));
        }
        int skipBeforeBatch = calls.size();
        if (kind.batchId != null) {
            calls.add(db.sql(BATCH_JOIN).set("tasks", rows.size()).set("batch", kind.batchId)
                .set("batch_member", kind.batchMember).set("topic", topicId));
        }
        if (kind.replaces()) {
            calls.add(db.sql(kind.insertion == Insertion.REPLACE ? SUPERSEDE : SUPERSEDE_WAITING).set("topic", topicId)
                .column("identifiers", rows, EncodedPush::identifier).set("limit", null));
        }
        if (kind.debounce) {
            calls.add(insertDebounce(topicId, rows));
        } else {
            Sql sql = kind.replaces() ? PUSH_REPLACE
                : kind.insertion == Insertion.COALESCE ? PUSH_COALESCE : PUSH;
            calls.add(insert(sql, topicId, kind, rows));
        }
        boolean joinedBatch = false;
        List<Pushed> pushed;
        try (Db.Results rs = db.run(conn, calls)) {
            for (int i = 0; i < skipBeforeBatch; i++) {
                rs.skip();
            }
            if (kind.batchId != null) {
                joinedBatch = rs.count() > 0;
            }
            if (kind.replaces()) {
                readyBatches.addAll(Effect.of(rs.list(Effect::read)).readyBatches);
            }
            if (kind.debounce) {
                pushed = rs.list(r -> new Pushed(r.getLong("task_id"), r.getString("identifier"),
                    r.getBoolean("inserted"), r.getBoolean("ready"), Db.time(r, "run_at")));
            } else {
                pushed = rs.list(r -> new Pushed(r.getLong("task_id"), r.getString("identifier"), r.getBoolean("inserted"), false, null));
            }
        }
        if (pushed.isEmpty()) {
            throw refused(conn, topicId, kind, joinedBatch, rows.size());
        }
        if (kind.debounce && wake != null) {
            for (Pushed p : pushed) {
                wake.record(p.ready, p.runAt);
            }
        }
        if (kind.insertion == Insertion.APPEND) {
            for (int i = 0; i < pushed.size(); i++) {
                results[indexes.get(i)] = new PushResult(pushed.get(i).taskId, PushResult.Status.ENQUEUED);
            }
            return;
        }
        Map<Object, Pushed> byKey = new HashMap<>();
        pushed.forEach(p -> byKey.put(p.key, p));
        answer(kind, items, indexes, merged, byKey, results);
    }

    /** Those of the pushes that become a task each, by {@link Kind#key}. */
    private static Map<Object, EncodedPush> merged(Kind kind, List<EncodedPush> items, List<Integer> indexes) {
        Map<Object, EncodedPush> merged = new LinkedHashMap<>();
        for (int i : indexes) {
            merged.merge(kind.key(items.get(i), i), items.get(i), kind::merge);
        }
        return merged;
    }

    /** The first push of a key gets what became of its task, and the others count as merged with it. */
    private static void answer(
        Kind kind, List<EncodedPush> items, List<Integer> indexes, Map<Object, EncodedPush> merged, Map<Object, Pushed> byKey,
        PushResult[] results
    ) {
        for (int i : indexes) {
            Object key = kind.key(items.get(i), i);
            Pushed p = Objects.requireNonNull(byKey.get(key));
            results[i] = new PushResult(p.taskId, kind.status(p.inserted, merged.remove(key) != null));
        }
    }

    /**
     * Runs {@link #PUSH_DEDUP} + {@link #DEDUP_RESOLVE}. Under READ COMMITTED, a conflicting task in {@code run_queue}
     * can finish and be deleted between the two statements, leaving {@code task_id = 0} for that key; we verify the
     * topic still exists and retry only the unresolved keys.
     */
    private void pushDedupGroup(
        Connection conn, int topicId, Kind kind, List<EncodedPush> items, List<Integer> indexes,
        boolean synchronousCommit, PushResult[] results
    ) throws SQLException {
        Map<Object, EncodedPush> merged = merged(kind, items, indexes);
        Map<Object, Pushed> byKey = new HashMap<>();
        List<EncodedPush> pending = List.copyOf(merged.values());
        for (int attempt = 1; attempt <= DEDUP_RESOLVE_MAX_ATTEMPTS && !pending.isEmpty(); attempt++) {
            List<Db.Call> calls = new ArrayList<>(3);
            if (!synchronousCommit) {
                calls.add(db.asyncCommit());
            }
            int skip = calls.size();
            calls.add(insert(PUSH_DEDUP, topicId, kind, pending));
            calls.add(db.sql(DEDUP_RESOLVE).set("topic", topicId).column("dedup_keys", pending, EncodedPush::dedupKey)
                .column("window_keys", pending, e -> e.dedupWindowMicros() != null ? e.dedupKey() : null));
            List<Pushed> pushed;
            try (Db.Results rs = db.run(conn, calls)) {
                for (int i = 0; i < skip; i++) {
                    rs.skip();
                }
                rs.skip(); // PUSH_DEDUP set_config
                pushed = rs.list(r -> new Pushed(r.getLong("task_id"), r.getString("dedup_key"),
                    r.getBoolean("inserted"), false, null));
            }
            List<EncodedPush> unresolved = new ArrayList<>();
            for (Pushed p : pushed) {
                if (p.taskId != 0L) {
                    byKey.put(p.key, p);
                } else {
                    unresolved.add(Objects.requireNonNull(merged.get(p.key)));
                }
            }
            if (unresolved.isEmpty()) {
                pending = List.of();
                continue;
            }
            if (!topicExists(conn, topicId)) {
                MissingTopicException missing = new MissingTopicException(topicId);
                throw byKey.isEmpty() ? missing : new SQLException("Topic " + topicId + " was deleted while pushing to it", missing);
            }
            pending = unresolved;
        }
        if (!pending.isEmpty()) {
            throw new SQLException("Deduplicated push for topic " + topicId + " could not resolve after "
                + DEDUP_RESOLVE_MAX_ATTEMPTS + " attempts due to concurrent completions");
        }
        answer(kind, items, indexes, merged, byKey, results);
    }

    private void pushCoalesceMergeGroup(
        Connection conn, int topicId, Kind kind, List<EncodedPush> items, List<Integer> indexes,
        boolean synchronousCommit, @Nullable PushWake wake, PushResult[] results
    ) throws SQLException {
        boolean manageTx = conn.getAutoCommit();
        if (manageTx) {
            conn.setAutoCommit(false);
        }
        try {
            boolean sentAsync = synchronousCommit;
            boolean wroteAny = false;
            for (int idx : indexes) {
                EncodedPush row = items.get(idx);
                EncodedPush.PayloadMerger merger = Objects.requireNonNull(row.payloadMerger(), "payloadMerger");
                try {
                    results[idx] = pushOneCoalesceMerge(conn, topicId, kind, row, merger, !sentAsync, wake);
                } catch (MissingTopicException e) {
                    throw wroteAny ? new SQLException("Topic " + topicId + " was deleted while pushing to it", e) : e;
                }
                sentAsync = true;
                wroteAny = true;
            }
            if (manageTx) {
                conn.commit();
            }
        } catch (Throwable t) {
            if (manageTx) {
                try {
                    conn.rollback();
                } catch (SQLException e) {
                    t.addSuppressed(e);
                }
            }
            throw t;
        } finally {
            if (manageTx && !conn.isClosed()) {
                try {
                    conn.setAutoCommit(true);
                } catch (SQLException ignored) {
                    // caller's broken connection will be discarded
                }
            }
        }
    }

    private PushResult pushOneCoalesceMerge(
        Connection conn, int topicId, Kind kind, EncodedPush row, EncodedPush.PayloadMerger merger,
        boolean sendAsync, @Nullable PushWake wake
    ) throws SQLException {
        boolean asyncPending = sendAsync;
        for (int attempt = 1; attempt <= COALESCE_MERGE_MAX_ATTEMPTS; attempt++) {
            List<Db.Call> insertCalls = new ArrayList<>(2);
            if (asyncPending) {
                insertCalls.add(db.asyncCommit());
                asyncPending = false;
            }
            insertCalls.add(insert(PUSH_COALESCE_INSERT, topicId, kind, List.of(row)));
            List<MergedRow> inserted;
            try (Db.Results rs = db.run(conn, insertCalls)) {
                if (insertCalls.size() == 2) {
                    rs.skip();
                }
                inserted = rs.list(r -> new MergedRow(r.getLong("task_id"), r.getBoolean("ready"), Db.time(r, "run_at")));
            }
            if (!inserted.isEmpty()) {
                MergedRow created = inserted.getFirst();
                if (wake != null) {
                    wake.record(created.ready, created.runAt);
                }
                return new PushResult(created.taskId, PushResult.Status.ENQUEUED);
            }

            LockedRow locked = db.sql(COALESCE_LOCK)
                .set("topic", topicId)
                .set("identifier", row.identifier())
                .one(conn, r -> new LockedRow(r.getLong("task_id"), r.getString("content_type"), r.getBytes("payload")));
            if (locked == null) {
                if (!topicExists(conn, topicId)) {
                    throw new MissingTopicException(topicId);
                }
                continue;
            }

            byte @Nullable [] mergedPayload = merger.merge(locked.payload, locked.contentType);
            MergedRow updated = db.sql(COALESCE_UPDATE)
                .set("topic", topicId)
                .set("task_id", locked.taskId)
                .set("priority", row.priority())
                .set("run_at", row.runAt())
                .set("delay_us", row.delayMicros())
                .set("max_wait_us", row.debounceMaxWaitMicros())
                .set("ttl_us", row.ttlMicros())
                .set("content_type", row.contentType())
                .set("payload", mergedPayload)
                .set("headers", row.headersJson())
                .set("system_meta", row.systemMetaJson())
                .set("parent_id", row.parentId())
                .set("root_id", row.rootId())
                .one(conn, r -> new MergedRow(r.getLong("task_id"), r.getBoolean("ready"), Db.time(r, "run_at")));
            if (updated != null) {
                if (wake != null) {
                    wake.record(updated.ready, updated.runAt);
                }
                return new PushResult(updated.taskId, PushResult.Status.COALESCED);
            }
            if (!topicExists(conn, topicId)) {
                throw new MissingTopicException(topicId);
            }
        }
        throw new SQLException("Coalesce merge for topic " + topicId + " identifier '" + row.identifier()
            + "' could not complete after " + COALESCE_MERGE_MAX_ATTEMPTS + " attempts due to concurrent modifications");
    }

    private static boolean topicExists(Connection conn, int topicId) throws SQLException {
        try (var ps = conn.prepareStatement("SELECT 1 FROM varde.topic WHERE id = ?")) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private Db.Call insertDebounce(int topicId, List<EncodedPush> rows) {
        return db.sql(PUSH_DEBOUNCE).set("topic", topicId)
            .column("identifiers", rows, EncodedPush::identifier).column("content_types", rows, EncodedPush::contentType)
            .column("payloads", rows, EncodedPush::payload).column("headers", rows, EncodedPush::headersJson)
            .column("system_metas", rows, EncodedPush::systemMetaJson)
            .column("priorities", rows, e -> e.priority() != 0 ? e.priority() : null)
            .column("delays", rows, EncodedPush::delayMicros)
            .column("max_waits", rows, EncodedPush::debounceMaxWaitMicros)
            .column("ttls", rows, EncodedPush::ttlMicros).column("parent_ids", rows, EncodedPush::parentId)
            .column("root_ids", rows, EncodedPush::rootId);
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

    /** Why a push inserted nothing. Undoes a committed/in-tx {@code BATCH_JOIN} if the topic disappeared before {@code PUSH}. */
    private SQLException refused(Connection conn, int topicId, Kind kind, boolean joinedBatch, int joinedTasks)
            throws SQLException {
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
        if (joinedBatch && kind.batchId != null) {
            db.sql(BATCH_UNJOIN).set("tasks", joinedTasks).set("batch", kind.batchId).update(conn);
        }
        if (!topicExists) {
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
            + Codes.batchState(batchState).name().toLowerCase(Locale.ROOT) + " and takes no new tasks");
    }

    // ---- claim and commit ----

    /** A claim on a task. Every change to a running task has to match all of it, so that it does nothing once the claim is lost. */
    record Held(long taskId, long node, int claims, Instant createdAt) {}

    /** How an attempt ended. {@code kind} is one of the codes in {@code settle.sql}. */
    record Decided(
        Held claim, short kind, @Nullable String detail, @Nullable String trace, @Nullable String signature,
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

    /**
     * What became of the task: its outcome, or 0 when it went back to the queue until {@code runAt}. {@code followUp} is the topic
     * that got a task because this one is now a dead letter, or 0.
     */
    record Settled(long taskId, int topicId, int outcome, @Nullable Instant runAt, int followUp, List<Long> readyBatches) {
        static Settled read(ResultSet rs) throws SQLException {
            return new Settled(rs.getLong("task_id"), rs.getInt("topic_id"), rs.getInt("outcome"), Db.instant(rs, "run_at"),
                rs.getInt("follow_up"), Db.ids(rs, "ready_batches"));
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
                .column("traces", others, Decided::trace).column("signatures", others, Decided::signature)
                .column("delays", others, Decided::delayMicros));
        }
        if (claim != null) {
            claims.appendCalls(calls, claim);
        }
        Map<Long, Settled> settled = new HashMap<>();
        ClaimStore.Result claimResult = ClaimStore.Result.EMPTY;
        try (Db.Results rs = db.run(conn, calls)) {
            for (int i = 0; i < skip; i++) {
                rs.skip();
            }
            if (!lean.isEmpty()) {
                rs.list(r -> r.getLong(1)).forEach(id -> settled.put(id, new Settled(id, 0, 1, null, 0, List.of())));
            }
            if (!others.isEmpty()) {
                rs.list(Settled::read).forEach(s -> settled.put(s.taskId, s));
            }
            if (claim != null) {
                claimResult = claims.readResult(rs, claim);
            }
        }
        return new Committed(settled, claimResult.claimed(), claimResult.cursor(), claimResult.wrapped(),
            claimResult.tookNanos(), claimResult.oldest());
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

    /** Puts back, or finishes, what ran on nodes whose lease just ended. */
    Db.Call settleDeadNodes() {
        return db.sql(SETTLE_DEAD_NODES);
    }

    /**
     * What a takeover put back, and the claims that it left because someone has locked the task. Waiting for them would stop
     * all other housekeeping, or the heartbeat, for as long as an open transaction likes. {@link Housekeeper} tries them again.
     */
    record Takeover(List<Settled> settled, List<Held> locked) {
        static Takeover read(Db.Results results) throws SQLException {
            Takeover takeover = new Takeover(new ArrayList<>(), new ArrayList<>());
            results.list(rs -> {
                Instant createdAt = Db.instant(rs, "created_at");
                return createdAt == null ? takeover.settled.add(Settled.read(rs))
                    : takeover.locked.add(new Held(rs.getLong("task_id"), rs.getLong("node_id"), rs.getInt("claims"), createdAt));
            });
            return takeover;
        }
    }

    /**
     * Puts back everything that stopped and removed nodes still hold. {@code node} is one that just stopped, 0 for none,
     * or -1 to look only when a node stopped lately, because this reads the whole queue.
     */
    Takeover settleNodeless(Connection conn, long node) throws SQLException {
        try (Db.Results rs = db.run(conn, List.of(db.sql(JIT_OFF), db.sql(SETTLE_NODELESS).set("node", node)))) {
            rs.skip();
            return Takeover.read(rs);
        }
    }

    /** Puts back claims of this node that it does not know of, and ones that an earlier takeover left. */
    Db.Call settleLost(List<Held> lost) {
        return claims(SETTLE_LOST, lost);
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

    /** Only for a replaceable topic, whose tasks have an index for this. */
    Effect signal(Connection conn, int topicId, String identifier, String name, String value) throws SQLException {
        return Effect.of(db.sql(SIGNAL).set("topic", topicId).set("identifier", identifier).set("name", name).set("value", value)
            .list(conn, Effect::read));
    }
}
