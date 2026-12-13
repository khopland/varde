package io.github.khopland.varde.engine;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Pins a hot queue statement to the plan shape {@code HotStatementPlanTest} audits: its generic plan, with no
 * bitmap scans.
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
 * <p>The settings travel in the same pipeline as the statement, so pinning costs no round trip: one statement
 * saves the current values and sets {@link #SETTINGS}, then the pinned statement runs, then one statement puts the
 * saved values back. All three are {@code set_config(..., true)}, local to the transaction, so the settings apply to
 * the pinned statement only: not to the commit hooks that run after it in the same transaction, and never to a
 * pooled connection. If the pinned statement fails, the transaction (or the driver's savepoint) rolls them back.
 * With {@code preferQueryMode=simple} the driver sends the statements separately, so the settings have no effect,
 * but the statement still runs.
 */
final class HotPlan {

    /** The planner settings each pinned statement runs with. */
    static final Map<String, String> SETTINGS = Map.of("plan_cache_mode", "force_generic_plan", "enable_bitmapscan", "off");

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

    /** Returns {@code sql} wrapped in the statements that set {@link #SETTINGS} for it and restore them after. */
    static String pin(String sql) {
        return PREFIX + sql.stripTrailing() + SUFFIX;
    }

    /** Executes a statement built by {@link #pin} and returns the result set of the pinned statement. */
    static ResultSet executeQuery(PreparedStatement ps) throws SQLException {
        ps.execute();
        if (!ps.getMoreResults()) {
            throw new SQLException("Expected a result set after the plan settings");
        }
        return ps.getResultSet();
    }

    /** Executes a statement built by {@link #pin} and returns the update count of the pinned statement. */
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
