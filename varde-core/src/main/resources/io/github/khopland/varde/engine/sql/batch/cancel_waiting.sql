-- Cancels waiting members of batches whose cancel committed state = 3 before finishCancel() drained run_queue
-- (for example if the cancelling node crashed mid-way). Uses task_batch_cancelled_idx and LATERAL lookups through
-- run_queue_batch_idx (with task_id + 0 to prevent primary-key walks) so idle sweeps touch neither completed batches
-- nor unrelated queued tasks.
WITH cancelled AS MATERIALIZED (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.state = 3 AND b.pending_count > 0
    ORDER BY b.batch_id
),
done AS MATERIALIZED (
    SELECT {{> task/finish_columns}}, 2::smallint AS outcome, NULL::text AS detail, NULL::text AS error_signature, q.failures, q.errors
    FROM cancelled c,
         LATERAL (
             SELECT r.*
             FROM varde.run_queue r
             WHERE r.batch_id = c.batch_id AND r.node_id IS NULL
             ORDER BY r.task_id + 0
             LIMIT :limit::int
             FOR UPDATE SKIP LOCKED
         ) q
    LIMIT :limit::int
),
{{> task/finish_tail}}
SELECT d.topic_id, count(*)::int AS tasks, ARRAY(SELECT c.batch_id FROM counted c WHERE c.ready) AS ready_batches
FROM done d
GROUP BY d.topic_id
