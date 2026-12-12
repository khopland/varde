WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
),
ctx AS (
    SELECT
        t.ordering,
        t.block_lane_on_dead_letter,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
        )) AS can_claim,
        ((SELECT q0.lane_shard FROM varde.run_queue q0
          WHERE q0.topic_id = t.id
            AND q0.state = 0
            AND q0.lane_shard IS NOT NULL
          ORDER BY q0.lane_shard ASC
          LIMIT 1) IS NOT NULL) AS has_ready
    FROM varde.topic t
    WHERE t.id = ?
),
uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
locked AS MATERIALIZED (
    SELECT q.ctid AS tid
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE q.ctid = ANY (ARRAY(SELECT l.tid FROM locked l))
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
),
del_stats AS (
    SELECT count(*)::int AS done_count FROM del
),
ins_done AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
           d.topic_id, d.identifier, 1, d.claims, d.failures
    FROM del d
),
%s,
locked_shards AS MATERIALIZED (
    SELECT g.o AS off, sh.s AS lane_shard
    FROM generate_series(
        0,
        CASE WHEN (SELECT ds.done_count = ? FROM del_stats ds)
              AND COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.has_ready FROM ctx c), false)
             THEN 63 ELSE -1 END
    ) AS g(o)
    CROSS JOIN LATERAL (SELECT ((? + g.o) & 63)::smallint AS s) AS sh
    CROSS JOIN LATERAL (
        SELECT 1 AS has_work
        FROM varde.run_queue q
        WHERE q.topic_id = ?
          AND q.lane_shard = sh.s
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT 1
    ) w
    WHERE CASE
        WHEN w.has_work = 1 THEN pg_try_advisory_xact_lock(1001, ? | sh.s::int)
        ELSE false
    END
    LIMIT ?
)
SELECT
    ds.done_count,
    c.ordering,
    c.block_lane_on_dead_letter,
    c.can_claim,
    ts.tx_now,
    COALESCE((SELECT array_agg(ls.lane_shard ORDER BY ls.off) FROM locked_shards ls), '{}'::smallint[]) AS shards,
    COALESCE((SELECT max(ls.off) FROM locked_shards ls), -1) AS last_off
FROM del_stats ds
CROSS JOIN ts
LEFT JOIN ctx c ON true
