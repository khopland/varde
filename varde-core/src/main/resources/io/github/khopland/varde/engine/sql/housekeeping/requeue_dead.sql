WITH clk AS MATERIALIZED (
    SELECT (now() + (?::bigint * interval '1 microsecond'))             AS tx_now,
           (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS clock_now
),
requeue_in AS MATERIALIZED (
    SELECT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
crashed_in AS MATERIALIZED (
    SELECT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
cancel_in AS (
    SELECT id, claims FROM requeue_in
    UNION ALL
    SELECT id, claims FROM crashed_in
),
locked AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    JOIN cancel_in u ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.state = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
cancelled AS (
    DELETE FROM varde.run_queue q
    USING cancel_in u, locked l
    WHERE q.task_id = l.task_id
      AND q.task_id = u.id
      AND q.claims  = u.claims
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
    SELECT d.task_id, d.created_at, (SELECT c.tx_now FROM clk c),
           d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM cancelled d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
requeued AS (
    UPDATE varde.run_queue q
    SET state          = 0,
        node_id        = NULL,
        lease_requeues = LEAST(q.lease_requeues + 1, 32767)::smallint
    FROM requeue_in u, locked l
    WHERE q.task_id = l.task_id
      AND q.task_id = u.id
      AND q.claims  = u.claims
      AND q.state   = 1
      AND q.cancel_requested_at IS NULL
    RETURNING q.task_id, q.topic_id
),
crashed AS (
    DELETE FROM varde.run_queue q
    USING crashed_in u, locked l
    WHERE q.task_id = l.task_id
      AND q.task_id = u.id
      AND q.claims  = u.claims
      AND q.state   = 1
      AND q.cancel_requested_at IS NULL
    RETURNING q.*
),
crashed_dl AS (
    INSERT INTO varde.dead_letter (
        task_id, topic_id, identifier, claims, failures,
        created_at, dead_at, content_type, payload, headers, system_meta, last_error,
        parent_id, root_id, batch_id
    )
    SELECT
        d.task_id, d.topic_id, d.identifier, d.claims, d.failures,
        d.created_at, (SELECT c.tx_now FROM clk c), d.content_type, d.payload, d.headers, d.system_meta,
        'Exceeded maximum claim limit (suspected crash loop)',
        d.parent_id, d.root_id, d.batch_id
    FROM crashed d
    RETURNING topic_id
),
-- Batch members only: plain tasks have no batch_id, so this updates nothing for them
batch_deltas AS (
    SELECT y.batch_id, count(*) FILTER (WHERE y.dead = 0)::int AS cancelled,
           count(*) FILTER (WHERE y.dead = 1)::int AS dead
    FROM (
        SELECT z.batch_id, 0 AS dead FROM cancelled z WHERE z.batch_id IS NOT NULL
        UNION ALL
        SELECT x2.batch_id, 1 AS dead FROM crashed x2 WHERE x2.batch_id IS NOT NULL
    ) y
    GROUP BY y.batch_id
),
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT d.batch_id FROM batch_deltas d)
    ORDER BY b.batch_id
    FOR UPDATE
),
batch_counts AS (
    UPDATE varde.task_batch b
    SET cancelled_count   = b.cancelled_count + x.cancelled,
        dead_letter_count = b.dead_letter_count + x.dead,
        pending_count     = b.pending_count - (x.cancelled + x.dead)
    FROM batch_lock bl
    JOIN batch_deltas x ON x.batch_id = bl.batch_id
    WHERE b.batch_id = bl.batch_id
    RETURNING b.batch_id, b.state, b.pending_count
),
stopped AS (
    UPDATE varde.node n
    SET stopped_at = c.clock_now
    FROM clk c
    WHERE n.stopped_at IS NULL
      AND n.expires_at <= c.clock_now
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue q
          WHERE q.node_id = n.id
            AND q.state = 1
            AND q.task_id <> ALL (ARRAY(
                SELECT r.task_id FROM requeued r
                UNION ALL
                SELECT x.task_id FROM crashed x
                UNION ALL
                SELECT z.task_id FROM cancelled z
            ))
      )
)
SELECT
    (SELECT count(*) FROM requeued)::int AS requeued,
    ARRAY(
        SELECT r.topic_id FROM requeued r
        UNION SELECT d.topic_id FROM crashed_dl d
        UNION SELECT z.topic_id FROM cancelled z
    )                                    AS woken,
    (
        (SELECT count(*) FROM requeued)
        + (SELECT count(*) FROM crashed)
        + (SELECT count(*) FROM cancelled)
    )::int                               AS reclaimed,
    ARRAY(SELECT bc.batch_id FROM batch_counts bc WHERE bc.state = 1 AND bc.pending_count = 0) AS ready_batches
