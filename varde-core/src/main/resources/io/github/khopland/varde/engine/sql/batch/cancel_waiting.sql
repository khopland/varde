-- Cancels waiting members of batches whose cancel committed state = 3 before finishCancel() drained run_queue
-- (for example if the cancelling node crashed mid-way). Uses task_batch_finished_idx so sweeps touch neither
-- task_batch nor run_queue when no cancelled batch still has pending tasks.
WITH cancelled AS MATERIALIZED (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.state IN (2, 3) AND b.completed_at > :now - interval '1 hour'
      AND b.state = 3 AND b.pending_count > 0
),
done AS MATERIALIZED (
    SELECT {{> task/finish_columns}}, 2::smallint AS outcome, NULL::text AS detail, NULL::text AS error_signature, q.failures, q.errors
    FROM varde.run_queue q
    WHERE (SELECT count(*) > 0 FROM cancelled)
      AND q.node_id IS NULL
      AND q.batch_id = ANY (ARRAY(SELECT c.batch_id FROM cancelled c))
    ORDER BY q.task_id
    LIMIT :limit::int
    FOR UPDATE SKIP LOCKED
),
{{> task/finish_tail}}
SELECT d.topic_id, count(*)::int AS tasks, ARRAY(SELECT c.batch_id FROM counted c WHERE c.ready) AS ready_batches
FROM done d
GROUP BY d.topic_id
