WITH orphan_in AS MATERIALIZED (
    SELECT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
cancelled AS (
    DELETE FROM varde.run_queue q
    USING orphan_in u
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = ?
      AND q.state   = 1
      AND q.cancel_requested_at IS NOT NULL
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
ins_cancelled AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
           d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM cancelled d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
-- Batch members only: plain tasks have no batch_id, so this updates nothing for them
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT y.batch_id FROM cancelled y WHERE y.batch_id IS NOT NULL)
    ORDER BY b.batch_id
    FOR UPDATE
),
batch_counts AS (
    UPDATE varde.task_batch b
    SET cancelled_count = b.cancelled_count + x.n,
        pending_count = b.pending_count - x.n
    FROM batch_lock bl
    JOIN (SELECT y.batch_id, count(*)::int AS n FROM cancelled y WHERE y.batch_id IS NOT NULL GROUP BY y.batch_id) x
      ON x.batch_id = bl.batch_id
    WHERE b.batch_id = bl.batch_id
    RETURNING b.batch_id, b.state, b.pending_count
),
requeued AS (
    UPDATE varde.run_queue q
    SET state          = 0,
        node_id        = NULL,
        lease_requeues = LEAST(q.lease_requeues + 1, 32767)::smallint
    FROM orphan_in u
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = ?
      AND q.state   = 1
      AND q.cancel_requested_at IS NULL
    RETURNING q.task_id
)
SELECT (SELECT count(*) FROM requeued)::int AS requeued,
       ARRAY(SELECT bc.batch_id FROM batch_counts bc WHERE bc.state = 1 AND bc.pending_count = 0) AS ready_batches
