package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Pins a hot queue statement to the plan shape {@code HotStatementPlanTest} audits: its generic plan, with no
 * bitmap scans, run without JIT compilation.
 *
 * <p>{@code run_queue} churns: every claim leaves a dead entry in the ready index and every completion leaves one in
 * the active index until vacuum. A plain index scan steps over those entries once and marks them dead, so later
 * scans skip them. Two planner choices break that:
 * <ul>
 *   <li><b>Custom plans.</b> Postgres plans a prepared statement with its real parameters for the first five
 *       executions, and keeps doing so while those plans look cheaper than the generic one. A claim's custom plan
 *       knows the batch {@code LIMIT}; when the last {@code ANALYZE} saw no more ready rows than that, the ordered
 *       scan of the ready index looks pointless and the planner reads the whole ready set and sorts it. A backlog
 *       that grew after the {@code ANALYZE} is then read and sorted by every claim. The generic plan cannot see the
 *       {@code LIMIT} value, so it keeps the ordered scan that stops after {@code LIMIT} live rows.</li>
 *   <li><b>Bitmap scans.</b> A bitmap index scan reads every matching entry and never marks dead ones, so each
 *       scan walks every entry left since the last vacuum. At 1,800 tasks/s that reached 100M entries read per
 *       5 s and stalled claims for a minute at a time, until the next vacuum.</li>
 * </ul>
 *
 * <p>JIT is off because Postgres turns it on by estimated cost, not by how long a statement takes, and compiles again
 * on every execution. When nearly all ready tasks share one {@code SINGULAR} key, the statistics hold a single
 * identifier, so the planner expects the check for keys that are already running to rule out every row. It then
 * prices a claim as a read of the shard's whole backlog, although the claim stops after a few rows. With 100k such
 * tasks that estimate was four times the default {@code jit_above_cost}, and each claim spent 20-35 ms compiling for
 * well under a millisecond of work. Pinned statements touch few rows, so they have nothing to gain from JIT.
 *
 * <p>The settings travel in the same pipeline as the statement, so pinning costs no round trip. They are made with
 * {@code set_config(..., true)}, local to the transaction, so they never reach a pooled connection:
 * <ul>
 *   <li>In autocommit the statement's implicit transaction ends right after it, so one statement sets
 *       {@link #SETTINGS} before it and nothing more is needed.</li>
 *   <li>In a transaction, one statement saves the current values and sets {@link #SETTINGS}, and one after the pinned
 *       statement puts the saved values back, so the commit hooks that run next in the same transaction see the
 *       caller's settings. If the pinned statement fails, the transaction (or the driver's savepoint) rolls them
 *       back.</li>
 * </ul>
 * With {@code preferQueryMode=simple} the driver sends the statements separately, so the settings have no effect,
 * but the statement still runs.
 */
final class HotPlan {

    /** The planner settings each pinned statement runs with. */
    static final Map<String, String> SETTINGS = Map.of(
        "plan_cache_mode", "force_generic_plan", "enable_bitmapscan", "off", "jit", "off");

    /** Sets {@link #SETTINGS}; enough in autocommit, where the transaction ends with the pinned statement. */
    private static final String SET = "SELECT " + each(e -> "set_config('" + e.getKey() + "', '" + e.getValue() + "', true)")
        + ";\n";

    /** Sets {@link #SETTINGS} plus {@code synchronous_commit = off} locally for one autocommit statement. */
    private static final String SET_ASYNC = "SELECT "
        + each(e -> "set_config('" + e.getKey() + "', '" + e.getValue() + "', true)")
        + ", set_config('synchronous_commit', 'off', true);\n";

    private static final String ASYNC_ONLY_PREFIX = "SELECT set_config('synchronous_commit', 'off', true);\n";

    /**
     * Saves the current values in {@code varde.hot_plan_saved_*} placeholders, then sets {@link #SETTINGS}. The
     * materialized CTE is evaluated before the outer select list, so the save always happens first.
     */
    private static final String PREFIX = "WITH saved AS MATERIALIZED (SELECT "
        + each(e -> "set_config('" + saved(e.getKey()) + "', current_setting('" + e.getKey() + "'), true)")
        + ") SELECT "
        + each(e -> "set_config('" + e.getKey() + "', '" + e.getValue() + "', true)")
        + " FROM saved;\n";

    /**
     * Puts the saved values back. When nothing is saved (with {@code preferQueryMode=simple} each statement is its
     * own transaction, so the saved values are gone) it leaves the setting as it is.
     */
    private static final String SUFFIX = ";\nSELECT "
        + each(e -> "set_config('" + e.getKey() + "', coalesce(nullif(current_setting('" + saved(e.getKey())
            + "', true), ''), current_setting('" + e.getKey() + "')), true)");

    private HotPlan() {}

    /** A statement as sent in autocommit (sync or async) and in a transaction. */
    record Pinned(String autoCommit, String autoCommitAsync, String inTransaction) {}

    /** A non-pinned statement with a zero-RTT autocommit {@code synchronous_commit = off} variant. */
    record AsyncSql(String sync, String asyncAutoCommit) {
        static AsyncSql of(String sql) {
            String body = sql.stripTrailing();
            return new AsyncSql(body, ASYNC_ONLY_PREFIX + body);
        }
    }

    /** Returns {@code sql} with the statements that run it on {@link #SETTINGS}. */
    static Pinned pin(String sql) {
        String body = sql.stripTrailing();
        return new Pinned(SET + body, SET_ASYNC + body, PREFIX + body + SUFFIX);
    }

    /** Prepares the form of {@code pinned} that fits the connection's autocommit mode. */
    static PreparedStatement prepare(Connection conn, Pinned pinned) throws SQLException {
        return prepare(conn, pinned, true);
    }

    /** Prepares the form of {@code pinned} that fits autocommit mode and {@code synchronousCommit}. */
    static PreparedStatement prepare(Connection conn, Pinned pinned, boolean synchronousCommit) throws SQLException {
        if (conn.getAutoCommit()) {
            return conn.prepareStatement(synchronousCommit ? pinned.autoCommit() : pinned.autoCommitAsync());
        }
        return conn.prepareStatement(pinned.inTransaction());
    }

    /** Prepares {@code sql}, prepending {@code set_config('synchronous_commit', 'off', true)} only in autocommit. */
    static PreparedStatement prepare(Connection conn, AsyncSql sql, boolean synchronousCommit) throws SQLException {
        return conn.prepareStatement(!synchronousCommit && conn.getAutoCommit() ? sql.asyncAutoCommit() : sql.sync());
    }

    /** Executes a statement prepared via {@link #prepare(Connection, AsyncSql, boolean)}. */
    static ResultSet executeQuery(Connection conn, PreparedStatement ps, boolean synchronousCommit) throws SQLException {
        if (!synchronousCommit && conn.getAutoCommit()) {
            return executeQuery(ps);
        }
        return ps.executeQuery();
    }

    /** Executes a statement prepared by {@link #prepare} and returns the result set of the pinned statement. */
    static ResultSet executeQuery(PreparedStatement ps) throws SQLException {
        ps.execute();
        if (!ps.getMoreResults()) {
            throw new SQLException("Expected a result set after the plan settings");
        }
        return ps.getResultSet();
    }

    /** Executes a statement prepared by {@link #prepare} and returns the update count of the pinned statement. */
    static int executeUpdate(PreparedStatement ps) throws SQLException {
        ps.execute();
        if (ps.getMoreResults()) {
            throw new SQLException("Expected an update count after the plan settings");
        }
        return ps.getUpdateCount();
    }

    private static String saved(String setting) {
        return "varde.hot_plan_saved_" + setting;
    }

    private static String each(java.util.function.Function<Map.Entry<String, String>, String> f) {
        return SETTINGS.entrySet().stream().sorted(Map.Entry.comparingByKey()).map(f).collect(Collectors.joining(", "));
    }
}
