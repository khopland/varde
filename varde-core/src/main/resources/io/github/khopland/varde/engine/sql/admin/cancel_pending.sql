WITH topic AS (
    SELECT t.replaceable FROM varde.topic t WHERE t.id = ?
),
-- A replaceable topic's tasks are in run_queue_waiting_ident_idx; on any other topic only one branch runs, and it
-- scans the topic's waiting tasks.
waiting AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = ? AND q.identifier = ? AND q.replaceable AND q.claims = 0 AND q.state IN (0, 2)
      AND (SELECT replaceable FROM topic)
    UNION ALL
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = ? AND q.identifier = ? AND q.claims = 0 AND q.state IN (0, 2)
      AND NOT COALESCE((SELECT replaceable FROM topic), false)
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id = ANY (ARRAY(SELECT w.task_id FROM waiting w)) AND q.claims = 0 AND q.state IN (0, 2)
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
ins AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM del d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
-- Batch members only: plain tasks have no batch_id, so this updates nothing for them
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT d.batch_id FROM del d WHERE d.batch_id IS NOT NULL)
    ORDER BY b.batch_id
    FOR UPDATE
),
batch_counts AS (
    UPDATE varde.task_batch b
    SET cancelled_count = b.cancelled_count + x.n,
        pending_count   = b.pending_count - x.n
    FROM batch_lock bl
    JOIN (SELECT d.batch_id, count(*)::int AS n FROM del d WHERE d.batch_id IS NOT NULL GROUP BY d.batch_id) x
      ON x.batch_id = bl.batch_id
    WHERE b.batch_id = bl.batch_id
    RETURNING b.batch_id, b.state, b.pending_count
)
SELECT (SELECT count(*) FROM del)::int,
       ARRAY(SELECT bc.batch_id FROM batch_counts bc WHERE bc.state = 1 AND bc.pending_count = 0) AS ready_batches
