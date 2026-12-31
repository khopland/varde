package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** Loads and runs the claim SQL statements (FIFO, SINGULAR, FAIR, lane checks, oldest lookup, and idle-topic polls). */
final class ClaimStore {

    static final Sql CLAIM_FIFO = Sql.load("claim/fifo", "ordering", "0");
    static final Sql CLAIM_SINGULAR = Sql.load("claim/singular", "ordering", "1", "after", "", "h", "h");
    static final Sql CLAIM_FAIR = Sql.load("claim/fair", "ordering", "2", "after", "");
    /** The same, but without the tasks that {@link KeyedCursor} leaves out. */
    static final Sql CLAIM_SINGULAR_AFTER = Sql.load("claim/singular", "ordering", "1", "after", "{{> claim/after}}",
        "h", "{{> claim/first_of_key}}");
    static final Sql CLAIM_FAIR_AFTER = Sql.load("claim/fair", "ordering", "2", "after", "{{> claim/after}}");
    private static final Sql OLDEST = Sql.load("claim/oldest");
    static final Sql LANE_CHECK = Sql.load("claim/lane_check");
    private static final Sql READY_TOPICS = Sql.load("claim/ready_topics");

    private final Db db;

    ClaimStore(Db db) {
        this.db = db;
    }

    /** Result of reading a claim's result sets from a combined commit/claim round trip. */
    record Result(List<ClaimedRow> claimed, String cursor, boolean wrapped, long tookNanos, @Nullable Long oldest) {
        static final Result EMPTY = new Result(List.of(), "", true, 0L, null);
    }

    private record Oldest(@Nullable Long taskId, long tookMicros) {}

    /** {@code ended}: the claim got to the last key, and none has more tasks that may start. */
    private record KeyedRow(@Nullable ClaimedRow task, @Nullable String cursor, boolean ended, long tookMicros) {}

    /** Appends the SQL calls for {@code claim} (claim, optional lane check, optional oldest lookup) to {@code calls}. */
    void appendCalls(List<Db.Call> calls, TaskStore.Claim claim) {
        Db.Call call = db.sql(sql(claim))
            .set("topic", claim.topicId()).set("node", claim.nodeId()).set("limit", claim.limit()).set("cursor", claim.cursor());
        if (claim.ordering() != 0) {
            call.set("visit", claim.visit());
        }
        if (claim.after() != KeyedCursor.ALL) {
            call.set("after", claim.after());
        }
        calls.add(call);
        if (needsLaneCheck(claim)) {
            calls.add(db.sql(LANE_CHECK).set("topic", claim.topicId()));
        }
        if (claim.oldestAfter() != null) {
            calls.add(db.sql(OLDEST).set("topic", claim.topicId()).set("after", claim.oldestAfter()));
        }
    }

    /** Reads the result sets appended by {@link #appendCalls} in the same order. */
    Result readResult(Db.Results rs, TaskStore.Claim claim) throws SQLException {
        List<ClaimedRow> claimed = new ArrayList<>();
        String cursor = "";
        boolean wrapped = true;
        long tookMicros = 0;
        Long oldest = null;
        if (claim.ordering() == 0) {
            claimed.addAll(rs.list(row -> readClaimed(row, claim.nodeId())));
        } else {
            for (KeyedRow row : rs.list(row -> readKeyed(row, claim.nodeId()))) {
                if (row.task != null) {
                    claimed.add(row.task);
                }
                // Prioritized tasks alone can fill every claim. One that then passed no more keys has to start over too
                boolean passedNone = !claim.cursor().isEmpty() && claim.cursor().equals(row.cursor);
                wrapped = row.ended && (claimed.size() < claim.limit() || passedNone);
                cursor = wrapped || row.cursor == null ? "" : row.cursor;
                tookMicros = row.tookMicros;
            }
        }
        if (needsLaneCheck(claim)) {
            List<Long> blocked = rs.list(r -> r.getLong(1));
            claimed.removeIf(row -> blocked.contains(row.taskId()));
        }
        if (claim.oldestAfter() != null) {
            Oldest found = rs.list(r -> new Oldest(Db.id(r, "task_id"), r.getLong("took"))).getFirst();
            oldest = found.taskId;
            tookMicros += found.tookMicros;
        }
        claimed.sort(Comparator.comparingInt((ClaimedRow r) -> -r.priority()).thenComparingLong(ClaimedRow::taskId));
        return new Result(claimed, cursor, wrapped, tookMicros * 1_000L, oldest);
    }

    /** Finds which of {@code topics} have ready tasks past their respective {@code cursors}. */
    List<Integer> readyTopics(Connection conn, List<Integer> topics, List<Long> cursors) throws SQLException {
        Db.Call look = db.sql(READY_TOPICS).set("topics", topics).set("cursors", cursors);
        try (Db.Results results = db.run(conn, List.of(db.planSettings(), look))) {
            results.skip();
            return results.list(rs -> rs.getInt(1));
        }
    }

    private static Sql sql(TaskStore.Claim claim) {
        return switch (claim.ordering()) {
            case 0 -> CLAIM_FIFO;
            case 1 -> claim.after() == KeyedCursor.ALL ? CLAIM_SINGULAR : CLAIM_SINGULAR_AFTER;
            default -> claim.after() == KeyedCursor.ALL ? CLAIM_FAIR : CLAIM_FAIR_AFTER;
        };
    }

    private static boolean needsLaneCheck(TaskStore.Claim claim) {
        return claim.ordering() == 1 && claim.laneBlocking();
    }

    private static KeyedRow readKeyed(ResultSet rs, long node) throws SQLException {
        return new KeyedRow(rs.getObject("task_id") != null ? readClaimed(rs, node) : null, rs.getString("cursor"), rs.getBoolean("ended"),
            rs.getLong("took"));
    }

    private static ClaimedRow readClaimed(ResultSet rs, long node) throws SQLException {
        return new ClaimedRow(rs.getLong("task_id"), node, Db.time(rs, "created_at"), rs.getString("identifier"), rs.getInt("claims"),
            rs.getInt("failures"), rs.getShort("priority"), rs.getString("content_type"), rs.getBytes("payload"),
            HeadersJson.decode(rs.getString("headers")), HeadersJson.decode(rs.getString("system_meta")),
            Db.id(rs, "parent_id"), Db.id(rs, "root_id"), Db.id(rs, "batch_id"), rs.getBoolean("lean"),
            rs.getBoolean("cancel_requested"));
    }
}
