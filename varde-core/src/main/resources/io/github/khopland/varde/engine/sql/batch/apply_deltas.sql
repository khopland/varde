-- Moves finished members out of pending_count and into their outcome counters, one row per batch. Rows are
-- locked in batch_id order so two completion transactions touching the same batches never deadlock.
-- Returns the batches that are now sealed with nothing pending; the caller completes them in the same transaction.
WITH d AS (
    SELECT u.batch_id, u.succeeded, u.dead, u.cancelled, u.filtered
    FROM unnest(?::bigint[], ?::int4[], ?::int4[], ?::int4[], ?::int4[])
         AS u(batch_id, succeeded, dead, cancelled, filtered)
),
locked AS MATERIALIZED (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id = ANY (ARRAY(SELECT d.batch_id FROM d))
    ORDER BY b.batch_id
    FOR UPDATE OF b
),
upd AS (
    UPDATE varde.task_batch b
    SET succeeded_count   = b.succeeded_count + d.succeeded,
        dead_letter_count = b.dead_letter_count + d.dead,
        cancelled_count   = b.cancelled_count + d.cancelled,
        filtered_count    = b.filtered_count + d.filtered,
        pending_count     = b.pending_count - (d.succeeded + d.dead + d.cancelled + d.filtered)
    FROM d
    WHERE b.batch_id = d.batch_id
      AND b.batch_id = ANY (ARRAY(SELECT l.batch_id FROM locked l))
    RETURNING b.batch_id, b.state, b.pending_count
)
SELECT ARRAY(SELECT u.batch_id FROM upd u WHERE u.state = 1 AND u.pending_count = 0) AS ready
