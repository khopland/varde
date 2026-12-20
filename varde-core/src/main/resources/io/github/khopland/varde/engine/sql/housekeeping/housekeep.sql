WITH clk AS MATERIALIZED (
    SELECT (now() + (?::bigint * interval '1 microsecond'))             AS tx_now,
           (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS clock_now
),
due AS (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.state = 2
      AND q.run_at <= (SELECT c.tx_now FROM clk c)
    ORDER BY q.run_at ASC
    LIMIT ?
    FOR UPDATE OF q SKIP LOCKED
),
ttl AS (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.state IN (0, 2)
      AND q.expires_at IS NOT NULL
      AND q.expires_at <= (SELECT c.tx_now FROM clk c)
    ORDER BY q.expires_at ASC
    LIMIT ?
    FOR UPDATE OF q SKIP LOCKED
),
promoted AS (
    UPDATE varde.run_queue q
    SET state      = 0,
        lane_shard = CASE t.ordering
            WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
            WHEN 2 THEN (hashtext(COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
        END,
        fairness_key = CASE WHEN t.ordering = 2
            THEN COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier) END
    FROM varde.topic t
    WHERE q.task_id = ANY (ARRAY(SELECT d.task_id FROM due d))
      AND q.task_id <> ALL (ARRAY(SELECT x.task_id FROM ttl x))
      AND t.id = q.topic_id
    RETURNING q.task_id, q.topic_id
),
expired AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id = ANY (ARRAY(SELECT x.task_id FROM ttl x))
      AND q.state IN (0, 2)
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
expired_out AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT e.task_id, e.created_at, (SELECT c.tx_now FROM clk c), e.topic_id, e.identifier, 3, e.claims, e.failures,
           e.content_type, e.payload, e.headers, e.system_meta, e.parent_id, e.root_id, e.batch_id
    FROM expired e
    JOIN varde.topic t ON t.id = e.topic_id
    WHERE t.expired_retention_days > 0
    RETURNING topic_id
),
-- Batch members only: plain tasks have no batch_id, so this updates nothing for them
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT y.batch_id FROM expired y WHERE y.batch_id IS NOT NULL)
    ORDER BY b.batch_id
    FOR UPDATE
),
batch_counts AS (
    UPDATE varde.task_batch b
    SET expired_count = b.expired_count + x.n,
        pending_count = b.pending_count - x.n
    FROM batch_lock bl
    JOIN (SELECT y.batch_id, count(*)::int AS n FROM expired y WHERE y.batch_id IS NOT NULL GROUP BY y.batch_id) x
      ON x.batch_id = bl.batch_id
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
          SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
      )
),
-- Ready tasks shaped for another ordering than their topic's (pushed while its settings changed): FIFO tasks have
-- no lane, SINGULAR tasks a lane and no fairness key, FAIR tasks both. Each probe reads one ready index.
misaligned_unsharded AS (
    SELECT m.task_id
    FROM varde.topic t
    CROSS JOIN LATERAL (
        SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.topic_id = t.id
          AND q.state = 0
          AND q.lane_shard IS NULL
          AND (q.expires_at IS NULL OR q.expires_at > (SELECT c.tx_now FROM clk c))
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    ) m
    WHERE t.ordering IN (1, 2)
    LIMIT ?
),
misaligned_singular AS (
    SELECT m.task_id
    FROM varde.topic t
    CROSS JOIN LATERAL (
        SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.topic_id = t.id
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
          AND q.fairness_key IS NULL
          AND (q.expires_at IS NULL OR q.expires_at > (SELECT c.tx_now FROM clk c))
        ORDER BY q.lane_shard, q.priority DESC, q.task_id ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    ) m
    WHERE t.ordering IN (0, 2)
    LIMIT ?
),
misaligned_fair AS (
    SELECT m.task_id
    FROM varde.topic t
    CROSS JOIN LATERAL (
        SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.topic_id = t.id
          AND q.state = 0
          AND q.fairness_key IS NOT NULL
          AND (q.expires_at IS NULL OR q.expires_at > (SELECT c.tx_now FROM clk c))
        ORDER BY q.lane_shard, q.fairness_key, q.priority DESC, q.task_id ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    ) m
    WHERE t.ordering IN (0, 1)
    LIMIT ?
),
repaired AS (
    UPDATE varde.run_queue q
    SET lane_shard = CASE t.ordering
            WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
            WHEN 2 THEN (hashtext(COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
        END,
        fairness_key = CASE WHEN t.ordering = 2
            THEN COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier) END
    FROM varde.topic t
    WHERE q.task_id = ANY (ARRAY(
              SELECT m.task_id FROM misaligned_unsharded m
              UNION ALL SELECT m.task_id FROM misaligned_singular m
              UNION ALL SELECT m.task_id FROM misaligned_fair m))
      AND q.state = 0
      AND t.id = q.topic_id
    RETURNING q.topic_id
),
dead_nodes AS MATERIALIZED (
    SELECT n.id
    FROM varde.node n
    WHERE n.stopped_at IS NOT NULL
       OR n.expires_at <= (SELECT c.clock_now FROM clk c)
),
dead_q AS (
    SELECT d.task_id, d.topic_id, d.claims, d.lease_requeues
    FROM (
        SELECT q.task_id, q.topic_id, q.claims, q.lease_requeues
        FROM varde.run_queue q
        WHERE q.state = 1
          AND q.node_id IS NULL
        UNION ALL
        SELECT q.task_id, q.topic_id, q.claims, q.lease_requeues
        FROM varde.run_queue q
        WHERE q.state = 1
          AND q.node_id = ANY (ARRAY(SELECT dn.id FROM dead_nodes dn))
    ) d
    LIMIT ?
),
dead AS (
    SELECT
        q.task_id,
        q.claims,
        (q.lease_requeues >= GREATEST(5, t.retry_max_attempts)) AS crash_loop
    FROM dead_q q
    JOIN varde.topic t ON t.id = q.topic_id
),
dead_agg AS (
    SELECT array_agg(d.task_id) AS ids, array_agg(d.claims) AS claims, array_agg(d.crash_loop) AS crash
    FROM dead d
)
SELECT
    ((SELECT count(*) FROM promoted)
     + (SELECT count(*) FROM due d WHERE d.task_id = ANY (ARRAY(SELECT e.task_id FROM expired e))))::int
                                        AS promoted,
    (SELECT count(*) FROM expired)::int AS expired,
    ARRAY(
        SELECT p.topic_id FROM promoted p
        UNION SELECT e.topic_id FROM expired e
        UNION SELECT r.topic_id FROM repaired r
    )                                   AS woken,
    da.ids                                  AS dead_ids,
    da.claims                               AS dead_claims,
    da.crash                                AS dead_crash,
    LEAST(
        (SELECT min(q.run_at) FROM varde.run_queue q
         WHERE q.state = 2
           AND q.task_id <> ALL (ARRAY(
               SELECT p.task_id FROM promoted p
               UNION ALL
               SELECT e.task_id FROM expired e
           ))),
        (SELECT min(q.expires_at) FROM varde.run_queue q
         WHERE q.state IN (0, 2) AND q.expires_at IS NOT NULL
           AND q.task_id <> ALL (ARRAY(SELECT e.task_id FROM expired e))),
        (SELECT min(n.expires_at) FROM varde.node n
         WHERE n.stopped_at IS NULL AND n.expires_at > (SELECT c2.clock_now FROM clk c2))
    )                                       AS next_wake_at,
    c.clock_now                             AS server_now,
    ARRAY(SELECT bc.batch_id FROM batch_counts bc WHERE bc.state = 1 AND bc.pending_count = 0) AS ready_batches
FROM clk c, dead_agg da
