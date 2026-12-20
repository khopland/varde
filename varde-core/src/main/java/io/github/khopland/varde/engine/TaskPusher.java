package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import org.jspecify.annotations.Nullable;

/**
 * Enqueues tasks into {@code varde.run_queue} using plain Java + SQL CTEs (zero PL/pgSQL).
 *
 * <ul>
 *   <li>Single plain appends use a scalar {@code INSERT} (1 RTT, zero JDBC {@code Array} allocations).</li>
 *   <li>Multi-item plain appends run in a single {@code unnest} {@code INSERT} (1 RTT).</li>
 *   <li>{@code dedupKey} pushes pre-deduplicate in-batch keys and run in a single {@code ON CONFLICT DO NOTHING} CTE (1 RTT).</li>
 *   <li>{@code COALESCE} pushes pre-collapse in-batch identifiers and run in a single {@code ON CONFLICT DO UPDATE} CTE (1 RTT).</li>
 *   <li>Mixed batches partition into plain/dedup/coalesce/replace groups without downgrading to per-item loops,
 *       preserving original draft index order in the returned {@link PushResult} list. Where one identifier
 *       appears with different kinds, the batch is cut so those drafts take effect in the order given.</li>
 * </ul>
 */
final class TaskPusher {

    /** Single-item plain append: 1 RTT, zero {@code createArrayOf} allocations. */
    static final String SQL_PUSH_SINGLE_APPEND = Sql.load("push/push_single_append");
    private static final HotPlan.AsyncSql ASYNC_PUSH_SINGLE_APPEND = HotPlan.AsyncSql.of(SQL_PUSH_SINGLE_APPEND);

    /** Lean 3-array UNNEST append for immediate priority-0 items with no metadata/TTL/lineage. */
    static final String SQL_PUSH_LEAN_BATCH = Sql.load("push/push_lean_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_LEAN_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_LEAN_BATCH);

    /** Single-RTT multi-item plain append with inline relative delay/TTL computation. */
    static final String SQL_PUSH_SIMPLE_BATCH = Sql.load("push/push_simple_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_SIMPLE_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_SIMPLE_BATCH);

    /**
     * Single-RTT batched {@code dedupKey} push CTE (input {@code dedup_key}s are pre-deduplicated in Java).
     * Inserts into {@code run_queue} in canonical {@code dedup_key} order to prevent speculative-insert deadlocks,
     * and looks up pre-existing {@code task_id}s via {@code run_queue_dedup_uq}.
     */
    static final String SQL_PUSH_DEDUP_BATCH = Sql.load("push/push_dedup_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_DEDUP_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_DEDUP_BATCH);

    /**
     * Single-RTT batched {@code dedupKey(key, window)} push CTE: claims each key's window in
     * {@code varde.dedup_window} ({@code ON CONFLICT DO UPDATE ... WHERE} the window has ended) and inserts a task
     * only for the keys it claimed. Only pushes that ask for a window run it.
     */
    static final String SQL_PUSH_DEDUP_WINDOW_BATCH = Sql.load("push/push_dedup_window_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_DEDUP_WINDOW_BATCH =
        HotPlan.AsyncSql.of(SQL_PUSH_DEDUP_WINDOW_BATCH);

    /**
     * Single-RTT batched {@code COALESCE} upsert CTE (input identifiers are pre-collapsed in Java).
     * Upserts {@code run_queue} in canonical ascending {@code identifier} order to avoid cross-transaction
     * deadlocks, updating inline payload/headers on coalesced rows.
     */
    static final String SQL_PUSH_COALESCE_BATCH = Sql.load("push/push_coalesce_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_COALESCE_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_COALESCE_BATCH);

    /**
     * Single-RTT batched {@code REPLACE} CTE (input identifiers are pre-collapsed in Java so the last
     * draft per identifier wins). Locks and deletes existing non-active ({@code READY}/{@code SCHEDULED}/
     * {@code SUSPENDED}) rows and dead letters in canonical {@code task_id} order, records them as
     * {@code CANCELLED} in {@code task_outcome}, and inserts the replacement tasks.
     */
    static final String SQL_PUSH_REPLACE_BATCH = Sql.load("push/push_replace_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_REPLACE_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_REPLACE_BATCH);

    /**
     * Single-RTT batched {@code SUPERSEDE} CTE (input identifiers are pre-collapsed in Java so the last
     * draft per identifier wins). Locks and deletes existing waiting ({@code READY}/{@code SCHEDULED})
     * rows in canonical {@code task_id} order, records them as {@code CANCELLED} in {@code task_outcome},
     * and inserts the replacement tasks while leaving {@code SUSPENDED} rows and dead letters intact.
     */
    static final String SQL_PUSH_SUPERSEDE_BATCH = Sql.load("push/push_supersede_batch");
    private static final HotPlan.AsyncSql ASYNC_PUSH_SUPERSEDE_BATCH = HotPlan.AsyncSql.of(SQL_PUSH_SUPERSEDE_BATCH);

    private static final int KIND_APPEND = 0;
    private static final int KIND_DEDUP = 1;
    private static final int KIND_COALESCE = 2;
    private static final int KIND_REPLACE = 3;
    private static final int KIND_SUPERSEDE = 4;
    private static final int KIND_DEDUP_WINDOW = 5;

    private final DbClock clock;

    TaskPusher(DbClock clock) {
        this.clock = clock;
    }

    /**
     * True when {@link #pushBatch} writes {@code items} with exactly one data-modifying statement (all
     * items are of one kind: plain appends, {@code dedupKey} pushes, {@code COALESCE} pushes, or
     * {@code REPLACE} pushes), so the push is atomic on its own and may run with {@code autoCommit = true}.
     * The rare dedup race lookup that may follow is read-only.
     */
    static boolean isSingleStatement(List<EncodedPush> items) {
        if (items.isEmpty()) {
            return false;
        }
        int kind = kindOf(items.getFirst());
        for (int i = 1; i < items.size(); i++) {
            if (kindOf(items.get(i)) != kind) {
                return false;
            }
        }
        return true;
    }

    private static int kindOf(EncodedPush item) {
        if (item.dedupKey() != null) {
            return item.dedupWindowMicros() != null ? KIND_DEDUP_WINDOW : KIND_DEDUP;
        }
        return switch (item.insertion()) {
            case APPEND -> KIND_APPEND;
            case COALESCE -> item.suspended() ? KIND_APPEND : KIND_COALESCE;
            case REPLACE -> KIND_REPLACE;
            case SUPERSEDE -> KIND_SUPERSEDE;
        };
    }

    private static boolean isLean(EncodedPush e) {
        return !e.suspended()
            && isEmptyJson(e.headersJson())
            && isEmptyJson(e.systemMetaJson())
            && e.priority() == 0
            && e.runAt() == null
            && e.delayMicros() == null
            && e.expiresAt() == null
            && e.ttlMicros() == null
            && e.parentId() == null
            && e.rootId() == null;
    }

    private static boolean isEmptyJson(@Nullable String json) {
        return json == null || "{}".equals(json);
    }

    List<PushResult> pushBatch(Connection conn, int topicId, List<EncodedPush> items) throws SQLException {
        return pushBatch(conn, topicId, items, true);
    }

    List<PushResult> pushBatch(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit
    ) throws SQLException {
        if (items.isEmpty()) {
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();

        // Fast path: single plain append (no JDBC Array allocations)
        if (items.size() == 1) {
            EncodedPush only = items.getFirst();
            if (only.dedupKey() == null && only.insertion() == Insertion.APPEND) {
                return List.of(pushSingleAppend(conn, topicId, only, offsetMicros, synchronousCommit));
            }
        }

        // Zero-allocation pure plain-append check before partitioning
        boolean allPlainAppend = true;
        boolean allLean = true;
        for (int i = 0; i < items.size(); i++) {
            EncodedPush item = items.get(i);
            if (item.dedupKey() != null || item.insertion() != Insertion.APPEND) {
                allPlainAppend = false;
                break;
            }
            if (allLean && !isLean(item)) {
                allLean = false;
            }
        }
        if (allPlainAppend) {
            return allLean
                ? pushLeanBatch(conn, topicId, items, offsetMicros, synchronousCommit)
                : pushSimpleBatch(conn, topicId, items, offsetMicros, synchronousCommit);
        }

        PushResult[] results = new PushResult[items.size()];
        int from = 0;
        while (from < items.size()) {
            int to = segmentEnd(items, from);
            pushSegment(conn, topicId, items, from, to, offsetMicros, synchronousCommit, results);
            from = to;
        }
        return Arrays.asList(results);
    }

    /**
     * End (exclusive) of the longest run from {@code from} in which no identifier appears with two push kinds.
     * Such a run may be written one statement per kind: the kinds touch different identifiers, so their order
     * does not matter. Where an identifier changes kind, the drafts before and after must not trade places: a
     * {@code REPLACE} supersedes the appends pushed before it, never the ones pushed after it.
     */
    private static int segmentEnd(List<EncodedPush> items, int from) {
        Map<String, Integer> kindByIdentifier = new HashMap<>();
        for (int i = from; i < items.size(); i++) {
            EncodedPush item = items.get(i);
            int kind = kindOf(item);
            Integer earlier = kindByIdentifier.putIfAbsent(item.identifier(), kind);
            if (earlier != null && earlier != kind) {
                return i;
            }
        }
        return items.size();
    }

    /** Writes {@code items[from, to)} with one statement per push kind, kinds in first-seen order. */
    private static void pushSegment(
        Connection conn,
        int topicId,
        List<EncodedPush> items,
        int from,
        int to,
        long offsetMicros,
        boolean synchronousCommit,
        PushResult[] results
    ) throws SQLException {
        List<IndexedItem> appends = null;
        List<IndexedItem> dedups = null;
        List<IndexedItem> coalesces = null;
        List<IndexedItem> replaces = null;
        List<IndexedItem> supersedes = null;
        List<IndexedItem> windowed = null;
        int[] kindOrder = new int[6];
        int kindCount = 0;

        for (int i = from; i < to; i++) {
            EncodedPush item = items.get(i);
            switch (kindOf(item)) {
                case KIND_DEDUP -> {
                    if (dedups == null) {
                        dedups = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_DEDUP;
                    }
                    dedups.add(new IndexedItem(i, item));
                }
                case KIND_DEDUP_WINDOW -> {
                    if (windowed == null) {
                        windowed = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_DEDUP_WINDOW;
                    }
                    windowed.add(new IndexedItem(i, item));
                }
                case KIND_COALESCE -> {
                    if (coalesces == null) {
                        coalesces = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_COALESCE;
                    }
                    coalesces.add(new IndexedItem(i, item));
                }
                case KIND_REPLACE -> {
                    if (replaces == null) {
                        replaces = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_REPLACE;
                    }
                    replaces.add(new IndexedItem(i, item));
                }
                case KIND_SUPERSEDE -> {
                    if (supersedes == null) {
                        supersedes = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_SUPERSEDE;
                    }
                    supersedes.add(new IndexedItem(i, item));
                }
                default -> {
                    if (appends == null) {
                        appends = new ArrayList<>();
                        kindOrder[kindCount++] = KIND_APPEND;
                    }
                    appends.add(new IndexedItem(i, item));
                }
            }
        }

        for (int k = 0; k < kindCount; k++) {
            try {
                pushKind(conn, topicId, kindOrder[k], appends, dedups, coalesces, replaces, supersedes, windowed,
                    offsetMicros, synchronousCommit, results);
            } catch (MissingTopicException e) {
                if (from > 0 || k > 0) {
                    // Earlier statements already wrote to the topic: only a rollback can undo them
                    throw new SQLException("Topic " + topicId + " was deleted while pushing to it", e);
                }
                throw e;
            }
        }
    }

    private static void pushKind(
        Connection conn,
        int topicId,
        int kind,
        @Nullable List<IndexedItem> appends,
        @Nullable List<IndexedItem> dedups,
        @Nullable List<IndexedItem> coalesces,
        @Nullable List<IndexedItem> replaces,
        @Nullable List<IndexedItem> supersedes,
        @Nullable List<IndexedItem> windowed,
        long offsetMicros,
        boolean synchronousCommit,
        PushResult[] results
    ) throws SQLException {
        switch (kind) {
            case KIND_APPEND -> {
                List<IndexedItem> part = java.util.Objects.requireNonNull(appends);
                if (part.size() == 1) {
                    IndexedItem single = part.getFirst();
                    results[single.originalIdx()] = pushSingleAppend(
                        conn, topicId, single.item(), offsetMicros, synchronousCommit);
                } else {
                    List<EncodedPush> raw = new ArrayList<>(part.size());
                    boolean partLean = true;
                    for (IndexedItem ii : part) {
                        raw.add(ii.item());
                        if (partLean && !isLean(ii.item())) {
                            partLean = false;
                        }
                    }
                    List<PushResult> sub = partLean
                        ? pushLeanBatch(conn, topicId, raw, offsetMicros, synchronousCommit)
                        : pushSimpleBatch(conn, topicId, raw, offsetMicros, synchronousCommit);
                    for (int j = 0; j < part.size(); j++) {
                        results[part.get(j).originalIdx()] = sub.get(j);
                    }
                }
            }
            case KIND_DEDUP -> pushDedupBatch(
                conn, topicId, java.util.Objects.requireNonNull(dedups), offsetMicros, synchronousCommit, false,
                results);
            case KIND_DEDUP_WINDOW -> pushDedupBatch(
                conn, topicId, java.util.Objects.requireNonNull(windowed), offsetMicros, synchronousCommit, true,
                results);
            case KIND_COALESCE -> pushCoalesceBatch(
                conn, topicId, java.util.Objects.requireNonNull(coalesces), offsetMicros, synchronousCommit, results);
            case KIND_REPLACE -> pushReplaceOrSupersedeBatch(
                conn, topicId, java.util.Objects.requireNonNull(replaces), offsetMicros, synchronousCommit,
                ASYNC_PUSH_REPLACE_BATCH, true, results);
            case KIND_SUPERSEDE -> pushReplaceOrSupersedeBatch(
                conn, topicId, java.util.Objects.requireNonNull(supersedes), offsetMicros, synchronousCommit,
                ASYNC_PUSH_SUPERSEDE_BATCH, false, results);
            default -> throw new AssertionError("Unknown push partition kind: " + kind);
        }
    }

    /** Scalar single-item append (1 RTT, zero {@code conn.createArrayOf} calls). */
    private static PushResult pushSingleAppend(
        Connection conn,
        int topicId,
        EncodedPush e,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, ASYNC_PUSH_SINGLE_APPEND, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setInt(2, topicId);
            ps.setInt(3, topicId);
            ps.setString(4, e.identifier());
            ps.setString(5, e.contentType());
            if (e.payload() != null) {
                ps.setBytes(6, e.payload());
            } else {
                ps.setNull(6, Types.BINARY);
            }
            setNullableString(ps, 7, e.headersJson());
            setNullableString(ps, 8, e.systemMetaJson());
            setNullableLong(ps, 9, e.parentId());
            setNullableLong(ps, 10, e.rootId());
            ps.setShort(11, e.priority());
            setNullableTimestamp(ps, 12, e.runAt());
            setNullableLong(ps, 13, e.delayMicros());
            setNullableTimestamp(ps, 14, e.expiresAt());
            setNullableLong(ps, 15, e.ttlMicros());
            ps.setBoolean(16, e.suspended());
            setNullableString(ps, 17, e.suspendReason());
            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                if (!rs.next()) {
                    throw new MissingTopicException(topicId);
                }
                return new PushResult(rs.getLong(1), PushResult.Status.ENQUEUED);
            }
        }
    }

    /** Lean 3-array UNNEST append for immediate priority-0 items with no metadata/TTL/lineage. */
    private static List<PushResult> pushLeanBatch(
        Connection conn,
        int topicId,
        List<EncodedPush> items,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        int n = items.size();
        String[] identifiers = new String[n];
        String[] contentTypes = new String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        for (int i = 0; i < n; i++) {
            EncodedPush e = items.get(i);
            identifiers[i] = e.identifier();
            contentTypes[i] = e.contentType();
            payloads[i] = e.payload();
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, ASYNC_PUSH_LEAN_BATCH, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setInt(2, topicId);
            ps.setInt(3, topicId);
            ps.setArray(4, conn.createArrayOf("text", identifiers));
            ps.setArray(5, conn.createArrayOf("text", contentTypes));
            ps.setArray(6, conn.createArrayOf("bytea", payloads));

            List<PushResult> results = new ArrayList<>(n);
            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                while (rs.next()) {
                    results.add(new PushResult(rs.getLong(1), PushResult.Status.ENQUEUED));
                }
            }
            requireTopic(topicId, !results.isEmpty());
            return results;
        }
    }

    /** Single round-trip direct UNNEST for plain appends with metadata/delay/TTL/priority/lineage. */
    private static List<PushResult> pushSimpleBatch(
        Connection conn,
        int topicId,
        List<EncodedPush> items,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        int n = items.size();
        PushColumns columns = new PushColumns(n, true);
        for (int i = 0; i < n; i++) {
            columns.set(i, items.get(i));
        }

        try (PreparedStatement ps = HotPlan.prepare(conn, ASYNC_PUSH_SIMPLE_BATCH, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setInt(2, topicId);
            ps.setInt(3, topicId);
            columns.bind(conn, ps, 4, null);

            List<PushResult> results = new ArrayList<>(n);
            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                while (rs.next()) {
                    results.add(new PushResult(rs.getLong(1), PushResult.Status.ENQUEUED));
                }
            }
            requireTopic(topicId, !results.isEmpty());
            return results;
        }
    }

    /**
     * Batched {@code dedupKey} push with deterministic in-batch deduplication (1 RTT in the common case). With
     * {@code windowed}, every item carries a {@code dedupWindowMicros} and the push claims each key's window too.
     */
    private static void pushDedupBatch(
        Connection conn,
        int topicId,
        List<IndexedItem> items,
        long offsetMicros,
        boolean synchronousCommit,
        boolean windowed,
        PushResult[] results
    ) throws SQLException {
        Map<String, DedupGroup> byKey = new LinkedHashMap<>();
        for (IndexedItem ii : items) {
            String key = java.util.Objects.requireNonNull(ii.item().dedupKey());
            DedupGroup existing = byKey.get(key);
            if (existing == null) {
                byKey.put(key, new DedupGroup(ii.originalIdx(), ii.item()));
            } else {
                existing.duplicateIndices.add(ii.originalIdx());
            }
        }

        List<DedupGroup> groups = new ArrayList<>(byKey.values());
        int n = groups.size();
        String[] dedupKeys = new String[n];
        PushColumns columns = new PushColumns(n, true);
        for (int i = 0; i < n; i++) {
            EncodedPush e = groups.get(i).winner;
            columns.set(i, e);
            dedupKeys[i] = java.util.Objects.requireNonNull(e.dedupKey());
        }

        long[] resolvedIds = new long[n];
        boolean[] insertedFlags = new boolean[n];
        List<Integer> missingLookupIndices = null;
        boolean any = false;

        HotPlan.AsyncSql sql = windowed ? ASYNC_PUSH_DEDUP_WINDOW_BATCH : ASYNC_PUSH_DEDUP_BATCH;
        try (PreparedStatement ps = HotPlan.prepare(conn, sql, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setInt(2, topicId);
            int p = columns.bind(conn, ps, 3, dedupKeys);
            if (windowed) {
                Long[] windows = new Long[n];
                for (int i = 0; i < n; i++) {
                    windows[i] = java.util.Objects.requireNonNull(groups.get(i).winner.dedupWindowMicros());
                }
                ps.setArray(p++, conn.createArrayOf("bigint", windows));
                ps.setInt(p++, topicId); // dedup_window insert
                ps.setInt(p++, topicId); // queued-task check
                ps.setInt(p++, topicId); // run_queue insert
                ps.setInt(p++, topicId); // existing task lookup
                ps.setInt(p, topicId);   // window lookup
            } else {
                ps.setInt(p++, topicId);
                ps.setInt(p, topicId);
            }

            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                while (rs.next()) {
                    int idx = rs.getInt(1) - 1;
                    long taskId = rs.getLong(2);
                    boolean inserted = rs.getBoolean(3);
                    any = true;
                    resolvedIds[idx] = taskId;
                    insertedFlags[idx] = inserted;
                    if (!inserted && taskId == 0L) {
                        if (missingLookupIndices == null) {
                            missingLookupIndices = new ArrayList<>();
                        }
                        missingLookupIndices.add(idx);
                    }
                }
            }
        }

        requireTopic(topicId, any);

        // Rare concurrent race fallback: a peer tx committed the same dedupKey after our statement snapshot started.
        // Re-read those specific keys in a fresh READ COMMITTED snapshot.
        if (missingLookupIndices != null) {
            String[] lookupKeys = new String[missingLookupIndices.size()];
            for (int i = 0; i < missingLookupIndices.size(); i++) {
                lookupKeys[i] = dedupKeys[missingLookupIndices.get(i)];
            }
            Map<String, Long> found = new HashMap<>();
            String lookupSql = windowed
                ? Sql.load("push/push_dedup_window_lookup")
                : Sql.load("push/push_dedup_batch_lookup");
            try (PreparedStatement ps = conn.prepareStatement(lookupSql)) {
                if (windowed) {
                    ps.setArray(1, conn.createArrayOf("text", lookupKeys));
                    ps.setInt(2, topicId);
                    ps.setInt(3, topicId);
                } else {
                    ps.setInt(1, topicId);
                    ps.setArray(2, conn.createArrayOf("text", lookupKeys));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        found.put(rs.getString(1), rs.getLong(2));
                    }
                }
            }
            for (int idx : missingLookupIndices) {
                Long existingId = found.get(dedupKeys[idx]);
                if (existingId != null) {
                    resolvedIds[idx] = existingId;
                }
            }
        }

        for (int i = 0; i < n; i++) {
            DedupGroup g = groups.get(i);
            long id = resolvedIds[i];
            results[g.winnerOriginalIdx] = new PushResult(
                id,
                insertedFlags[i] ? PushResult.Status.ENQUEUED : PushResult.Status.DEDUPLICATED
            );
            for (int dupIdx : g.duplicateIndices) {
                results[dupIdx] = new PushResult(id, PushResult.Status.DEDUPLICATED);
            }
        }
    }

    /** Batched {@code COALESCE} push with in-batch identifier pre-collapse (1 RTT). */
    private static void pushCoalesceBatch(
        Connection conn,
        int topicId,
        List<IndexedItem> items,
        long offsetMicros,
        boolean synchronousCommit,
        PushResult[] results
    ) throws SQLException {
        Map<String, CoalesceGroup> byIdent = new LinkedHashMap<>();
        for (IndexedItem ii : items) {
            EncodedPush e = ii.item();
            CoalesceGroup g = byIdent.get(e.identifier());
            if (g == null) {
                byIdent.put(e.identifier(), new CoalesceGroup(ii.originalIdx(), e));
            } else {
                g.merge(ii.originalIdx(), e);
            }
        }

        List<CoalesceGroup> groups = new ArrayList<>(byIdent.values());
        int n = groups.size();
        PushColumns columns = new PushColumns(n, false);
        for (int i = 0; i < n; i++) {
            CoalesceGroup g = groups.get(i);
            columns.setContent(i, g.latest);
            columns.priorities[i] = g.maxPriority;
            columns.runAts[i] = g.minAbsRunAt != null ? Timestamp.from(g.minAbsRunAt) : null;
            columns.delayMicros[i] = g.minRelDelayMicros;
            columns.parentIds[i] = g.lastNonNullParentId;
            columns.rootIds[i] = g.lastNonNullRootId;
        }

        try (PreparedStatement ps = HotPlan.prepare(conn, ASYNC_PUSH_COALESCE_BATCH, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setInt(2, topicId);
            int p = columns.bind(conn, ps, 3, null);
            ps.setInt(p, topicId);

            boolean any = false;
            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                while (rs.next()) {
                    int idx = rs.getInt(1) - 1;
                    long taskId = rs.getLong(2);
                    boolean inserted = rs.getBoolean(3);
                    any = true;
                    CoalesceGroup g = groups.get(idx);
                    results[g.firstOriginalIdx] = new PushResult(
                        taskId,
                        inserted ? PushResult.Status.ENQUEUED : PushResult.Status.COALESCED
                    );
                    for (int dupIdx : g.mergedIndices) {
                        results[dupIdx] = new PushResult(taskId, PushResult.Status.COALESCED);
                    }
                }
            }
            requireTopic(topicId, any);
        }
    }

    /** Batched {@code REPLACE} or {@code SUPERSEDE} push with in-batch identifier pre-collapse (last draft per identifier wins, 1 RTT). */
    private static void pushReplaceOrSupersedeBatch(
        Connection conn,
        int topicId,
        List<IndexedItem> items,
        long offsetMicros,
        boolean synchronousCommit,
        HotPlan.AsyncSql sql,
        boolean clearsDeadLetters,
        PushResult[] results
    ) throws SQLException {
        Map<String, ReplaceGroup> byIdent = new LinkedHashMap<>();
        for (IndexedItem ii : items) {
            EncodedPush e = ii.item();
            ReplaceGroup g = byIdent.get(e.identifier());
            if (g == null) {
                byIdent.put(e.identifier(), new ReplaceGroup(ii.originalIdx(), e));
            } else {
                g.replaceWith(ii.originalIdx(), e);
            }
        }

        List<ReplaceGroup> groups = new ArrayList<>(byIdent.values());
        int n = groups.size();
        PushColumns columns = new PushColumns(n, true);
        for (int i = 0; i < n; i++) {
            columns.set(i, groups.get(i).winner);
        }

        try (PreparedStatement ps = HotPlan.prepare(conn, sql, synchronousCommit)) {
            int p = 1;
            ps.setLong(p++, offsetMicros);
            ps.setInt(p++, topicId);
            p = columns.bind(conn, ps, p, null);
            ps.setInt(p++, topicId);
            if (clearsDeadLetters) {
                ps.setInt(p++, topicId);
            }
            ps.setInt(p, topicId);

            boolean any = false;
            try (ResultSet rs = HotPlan.executeQuery(conn, ps, synchronousCommit)) {
                while (rs.next()) {
                    int idx = rs.getInt(1) - 1;
                    long taskId = rs.getLong(2);
                    any = true;
                    ReplaceGroup g = groups.get(idx);
                    PushResult res = new PushResult(taskId, PushResult.Status.ENQUEUED);
                    for (int origIdx : g.allIndices) {
                        results[origIdx] = res;
                    }
                }
            }
            requireTopic(topicId, any);
        }
    }

    /** Every push statement returns a row per input row, or none at all when {@code varde.topic} has no such id. */
    private static void requireTopic(int topicId, boolean wroteAny) throws MissingTopicException {
        if (!wroteAny) {
            throw new MissingTopicException(topicId);
        }
    }

    /**
     * The push wrote nothing because its topic id no longer exists: the topic was deleted, possibly by another
     * node, since the id was looked up. The caller resolves the topic name again and repeats the push.
     */
    static final class MissingTopicException extends SQLException {
        private static final long serialVersionUID = 1L;

        MissingTopicException(int topicId) {
            super("Topic " + topicId + " does not exist");
        }
    }

    /**
     * The per-row columns of a batched push, bound as one array parameter each, in the order every batch statement
     * takes them. Coalescing pushes leave out the two suspend columns.
     */
    private static final class PushColumns {
        final String[] identifiers;
        final String[] contentTypes;
        final byte[] @Nullable [] payloads;
        final @Nullable String[] headers;
        final @Nullable String[] systemMetas;
        final Short[] priorities;
        final @Nullable Timestamp[] runAts;
        final @Nullable Long[] delayMicros;
        final @Nullable Timestamp[] expiresAts;
        final @Nullable Long[] ttlMicros;
        final @Nullable Long[] parentIds;
        final @Nullable Long[] rootIds;
        final Boolean @Nullable [] suspended;
        final @Nullable String @Nullable [] suspendReasons;

        PushColumns(int n, boolean withSuspend) {
            identifiers = new String[n];
            contentTypes = new String[n];
            payloads = new byte[n][];
            headers = new @Nullable String[n];
            systemMetas = new @Nullable String[n];
            priorities = new Short[n];
            runAts = new @Nullable Timestamp[n];
            delayMicros = new @Nullable Long[n];
            expiresAts = new @Nullable Timestamp[n];
            ttlMicros = new @Nullable Long[n];
            parentIds = new @Nullable Long[n];
            rootIds = new @Nullable Long[n];
            suspended = withSuspend ? new Boolean[n] : null;
            suspendReasons = withSuspend ? new @Nullable String[n] : null;
        }

        /** Row {@code i} is {@code e} as it stands. */
        void set(int i, EncodedPush e) {
            setContent(i, e);
            priorities[i] = e.priority();
            runAts[i] = e.runAt() != null ? Timestamp.from(e.runAt()) : null;
            delayMicros[i] = e.delayMicros();
            parentIds[i] = e.parentId();
            rootIds[i] = e.rootId();
            if (suspended != null && suspendReasons != null) {
                suspended[i] = e.suspended();
                suspendReasons[i] = e.suspendReason();
            }
        }

        /** Row {@code i}'s content and expiry from {@code e}; the caller sets priority, timing and lineage. */
        void setContent(int i, EncodedPush e) {
            identifiers[i] = e.identifier();
            contentTypes[i] = e.contentType();
            payloads[i] = e.payload();
            headers[i] = e.headersJson();
            systemMetas[i] = e.systemMetaJson();
            expiresAts[i] = e.expiresAt() != null ? Timestamp.from(e.expiresAt()) : null;
            ttlMicros[i] = e.ttlMicros();
        }

        /**
         * Binds the columns from parameter {@code p}, with {@code dedupKeys} right after the identifiers when given,
         * and returns the next parameter index.
         */
        int bind(Connection conn, PreparedStatement ps, int p, String @Nullable [] dedupKeys) throws SQLException {
            ps.setArray(p++, conn.createArrayOf("text", identifiers));
            if (dedupKeys != null) {
                ps.setArray(p++, conn.createArrayOf("text", dedupKeys));
            }
            ps.setArray(p++, conn.createArrayOf("text", contentTypes));
            ps.setArray(p++, conn.createArrayOf("bytea", payloads));
            ps.setArray(p++, conn.createArrayOf("text", headers));
            ps.setArray(p++, conn.createArrayOf("text", systemMetas));
            ps.setArray(p++, conn.createArrayOf("int2", priorities));
            ps.setArray(p++, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(p++, conn.createArrayOf("bigint", delayMicros));
            ps.setArray(p++, conn.createArrayOf("timestamptz", expiresAts));
            ps.setArray(p++, conn.createArrayOf("bigint", ttlMicros));
            ps.setArray(p++, conn.createArrayOf("bigint", parentIds));
            ps.setArray(p++, conn.createArrayOf("bigint", rootIds));
            if (suspended != null && suspendReasons != null) {
                ps.setArray(p++, conn.createArrayOf("boolean", suspended));
                ps.setArray(p++, conn.createArrayOf("text", suspendReasons));
            }
            return p;
        }
    }

    private static final class ReplaceGroup {
        final List<Integer> allIndices = new ArrayList<>();
        EncodedPush winner;

        ReplaceGroup(int originalIdx, EncodedPush first) {
            this.allIndices.add(originalIdx);
            this.winner = first;
        }

        void replaceWith(int originalIdx, EncodedPush next) {
            this.allIndices.add(originalIdx);
            this.winner = next;
        }
    }

    private static void setNullableTimestamp(PreparedStatement ps, int idx, @Nullable Instant value)
            throws SQLException {
        if (value != null) {
            ps.setTimestamp(idx, Timestamp.from(value));
        } else {
            ps.setNull(idx, Types.TIMESTAMP_WITH_TIMEZONE);
        }
    }

    private static void setNullableString(PreparedStatement ps, int idx, @Nullable String value) throws SQLException {
        if (value != null) {
            ps.setString(idx, value);
        } else {
            ps.setNull(idx, Types.VARCHAR);
        }
    }

    private static void setNullableLong(PreparedStatement ps, int idx, @Nullable Long value) throws SQLException {
        if (value != null) {
            ps.setLong(idx, value);
        } else {
            ps.setNull(idx, Types.BIGINT);
        }
    }

    private record IndexedItem(int originalIdx, EncodedPush item) {}

    private static final class DedupGroup {
        final int winnerOriginalIdx;
        final EncodedPush winner;
        final List<Integer> duplicateIndices = new ArrayList<>();

        DedupGroup(int winnerOriginalIdx, EncodedPush winner) {
            this.winnerOriginalIdx = winnerOriginalIdx;
            this.winner = winner;
        }
    }

    private static final class CoalesceGroup {
        final int firstOriginalIdx;
        final List<Integer> mergedIndices = new ArrayList<>();
        EncodedPush latest;
        short maxPriority;
        @Nullable Instant minAbsRunAt;
        @Nullable Long minRelDelayMicros;
        @Nullable Long lastNonNullParentId;
        @Nullable Long lastNonNullRootId;

        CoalesceGroup(int firstOriginalIdx, EncodedPush first) {
            this.firstOriginalIdx = firstOriginalIdx;
            this.latest = first;
            this.maxPriority = first.priority();
            this.lastNonNullParentId = first.parentId();
            this.lastNonNullRootId = first.rootId();
            absorbRunAt(first);
        }

        void merge(int originalIdx, EncodedPush next) {
            mergedIndices.add(originalIdx);
            latest = next;
            if (next.priority() > maxPriority) {
                maxPriority = next.priority();
            }
            if (next.parentId() != null) {
                lastNonNullParentId = next.parentId();
            }
            if (next.rootId() != null) {
                lastNonNullRootId = next.rootId();
            }
            absorbRunAt(next);
        }

        private void absorbRunAt(EncodedPush item) {
            if (item.runAt() != null) {
                if (minAbsRunAt == null || item.runAt().isBefore(minAbsRunAt)) {
                    minAbsRunAt = item.runAt();
                }
            } else {
                long rel = item.delayMicros() != null && item.delayMicros() > 0L ? item.delayMicros() : 0L;
                if (minRelDelayMicros == null || rel < minRelDelayMicros) {
                    minRelDelayMicros = rel;
                }
            }
        }
    }
}
