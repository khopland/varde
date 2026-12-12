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
locked_shards AS MATERIALIZED (
    SELECT g.o AS off, sh.s AS lane_shard
    FROM generate_series(
        0,
        CASE WHEN COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.has_ready FROM ctx c), false) THEN 63 ELSE -1 END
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
    c.ordering,
    c.block_lane_on_dead_letter,
    c.can_claim,
    ts.tx_now,
    COALESCE((SELECT array_agg(ls.lane_shard ORDER BY ls.off) FROM locked_shards ls), '{}'::smallint[]) AS shards,
    COALESCE((SELECT max(ls.off) FROM locked_shards ls), -1) AS last_off
FROM ctx c, ts
