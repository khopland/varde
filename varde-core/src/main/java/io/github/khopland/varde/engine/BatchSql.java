package io.github.khopland.varde.engine;

import java.util.StringJoiner;

/**
 * SQL fragments that keep {@code varde.batch} counters in step with its children.
 *
 * <p>Every statement that finishes a task deletes its {@code run_queue} row. Each such statement
 * returns {@code q.batch_id} from that delete and appends {@link #track} to its {@code WITH} list,
 * so the count changes in the same transaction as the child's outcome. Varde ships no PL/pgSQL, so
 * this is plain SQL rather than a trigger. For tasks outside a batch the fragment works on zero
 * rows.
 *
 * <p>The {@code UPDATE} takes the batch row lock, and Postgres re-reads the row after waiting for a
 * concurrent finisher. So exactly one statement sees {@code pending} reach zero. That statement sets
 * {@code finished_at} and {@code result}, releases the matching held callback, and deletes the
 * callbacks it did not pick. Every later statement skips the row because {@code finished_at} is set.
 */
final class BatchSql {

    /** Outcome codes as in {@code task_outcome}, plus {@link #DEAD_LETTERED} for the dead-letter table. */
    static final int SUCCEEDED = 1;
    static final int CANCELLED = 2;
    static final int EXPIRED = 3;
    static final int FILTERED = 5;
    static final int DEAD_LETTERED = 6;

    /** {@code run_queue.state} of a callback task that waits for its batch to finish. */
    static final int HELD = 3;

    private BatchSql() {}

    /**
     * CTEs (no leading or trailing comma) that count the finished batch children returned by the given CTEs.
     *
     * @param sources pairs of (CTE name, outcome code); each CTE must return {@code batch_id}
     */
    static String track(Object... sources) {
        if (sources.length == 0 || sources.length % 2 != 0) {
            throw new IllegalArgumentException("track needs (cte, kind) pairs");
        }
        StringJoiner done = new StringJoiner("\n    UNION ALL\n    ");
        for (int i = 0; i < sources.length; i += 2) {
            String cte = (String) sources[i];
            int kind = (Integer) sources[i + 1];
            done.add("SELECT s.batch_id, " + kind + " AS kind FROM " + cte + " s WHERE s.batch_id IS NOT NULL");
        }
        return """
            batch_done AS (
                %s
            ),
            batch_lock AS MATERIALIZED (
                SELECT b.id
                FROM varde.batch b
                WHERE b.id IN (SELECT d.batch_id FROM batch_done d)
                  AND b.finished_at IS NULL
                ORDER BY b.id ASC
                FOR UPDATE
            ),
            batch_upd AS (
                UPDATE varde.batch b
                SET pending       = b.pending - x.n,
                    succeeded     = b.succeeded + x.succeeded,
                    filtered      = b.filtered + x.filtered,
                    cancelled     = b.cancelled + x.cancelled,
                    expired       = b.expired + x.expired,
                    dead_lettered = b.dead_lettered + x.dead_lettered,
                    finished_at   = CASE WHEN b.pending - x.n <= 0 THEN now() END,
                    result        = CASE
                        WHEN b.pending - x.n > 0 THEN NULL
                        WHEN b.dead_lettered + x.dead_lettered + b.expired + x.expired > 0 THEN 2
                        WHEN b.discarded > 0 THEN 3
                        WHEN b.cancelled + x.cancelled > 0 THEN 4
                        ELSE 1
                    END::smallint
                FROM (
                    SELECT d.batch_id,
                           count(*)::int                                AS n,
                           count(*) FILTER (WHERE d.kind = 1)::int      AS succeeded,
                           count(*) FILTER (WHERE d.kind = 2)::int      AS cancelled,
                           count(*) FILTER (WHERE d.kind = 3)::int      AS expired,
                           count(*) FILTER (WHERE d.kind = 5)::int      AS filtered,
                           count(*) FILTER (WHERE d.kind = 6)::int      AS dead_lettered
                    FROM batch_done d
                    GROUP BY d.batch_id
                ) x
                WHERE b.id = x.batch_id
                  AND b.id IN (SELECT bl.id FROM batch_lock bl)
                  AND b.finished_at IS NULL
                RETURNING b.id, b.result, b.on_completed, b.on_exhausted, b.on_discarded, b.on_cancelled
            ),
            batch_fired AS (
                SELECT u.id,
                       CASE u.result
                           WHEN 1 THEN u.on_completed
                           WHEN 2 THEN u.on_exhausted
                           WHEN 3 THEN u.on_discarded
                           WHEN 4 THEN u.on_cancelled
                       END AS fire,
                       ARRAY[u.on_completed, u.on_exhausted, u.on_discarded, u.on_cancelled] AS held
                FROM batch_upd u
                WHERE u.result IS NOT NULL
            ),
            batch_release AS (
                UPDATE varde.run_queue q
                SET state  = 0,
                    run_at = CASE WHEN pg_notify('varde' || '_ready', '0:' || q.topic_id) IS NOT NULL THEN now() ELSE now() END
                FROM batch_fired f
                WHERE q.task_id = f.fire
                  AND q.state = 3
                RETURNING q.task_id
            ),
            batch_unheld AS (
                DELETE FROM varde.run_queue q
                USING batch_fired f
                WHERE q.task_id = ANY (f.held)
                  AND q.task_id IS DISTINCT FROM f.fire
                  AND q.state = 3
            )
            """.formatted(done.toString());
    }

    /**
     * CTE (no leading or trailing comma) for statements that move dead letters returned by {@code cte} out of
     * the dead-letter table without finishing them: a revive puts the child back to pending, a discard
     * re-counts it as discarded. Finished batches are left alone.
     */
    static String deadLetterMoved(String cte, boolean revived) {
        String target = revived ? "pending = b.pending + x.n" : "discarded = b.discarded + x.n";
        return """
            batch_moved_lock AS MATERIALIZED (
                SELECT b.id
                FROM varde.batch b
                WHERE b.id IN (SELECT s.batch_id FROM %1$s s WHERE s.batch_id IS NOT NULL)
                  AND b.finished_at IS NULL
                ORDER BY b.id ASC
                FOR UPDATE
            ),
            batch_moved AS (
                UPDATE varde.batch b
                SET dead_lettered = b.dead_lettered - x.n,
                    %2$s
                FROM (
                    SELECT s.batch_id, count(*)::int AS n
                    FROM %1$s s
                    WHERE s.batch_id IS NOT NULL
                    GROUP BY s.batch_id
                ) x
                WHERE b.id = x.batch_id
                  AND b.id IN (SELECT bl.id FROM batch_moved_lock bl)
                  AND b.finished_at IS NULL
            )
            """.formatted(cte, target);
    }
}
