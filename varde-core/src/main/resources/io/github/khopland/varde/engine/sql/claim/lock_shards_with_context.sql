WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now,
           (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
),
ctx AS (
    SELECT
        t.ordering,
        t.lane_blocking,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (SELECT ts.wall_now FROM ts)
        )) AS can_claim,
        ((SELECT q0.lane_shard FROM varde.run_queue q0
          WHERE q0.topic_id = t.id
            AND q0.state = 0
            AND q0.lane_shard IS NOT NULL
            AND q0.fairness_key IS NULL
          ORDER BY q0.lane_shard ASC
          LIMIT 1) IS NOT NULL) AS has_ready
    FROM varde.topic t
    WHERE t.id = ?
),
locked_shards AS MATERIALIZED (
    SELECT g.o AS off, ss.topic_id, ss.lane_shard
    FROM generate_series(
        0,
        CASE WHEN COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.has_ready FROM ctx c), false) THEN 63 ELSE -1 END
    ) AS g(o)
    CROSS JOIN LATERAL (SELECT ((? + g.o) & 63)::smallint AS s) AS sh
    JOIN varde.singular_shard ss
      ON ss.topic_id = ? AND ss.lane_shard = sh.s
    CROSS JOIN LATERAL (
        SELECT 1 AS has_work
        FROM varde.run_queue q
        WHERE q.topic_id = ?
          AND q.lane_shard = sh.s
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
          AND q.fairness_key IS NULL
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT 1
    ) w
    WHERE w.has_work = 1
    LIMIT ?
    FOR UPDATE OF ss SKIP LOCKED
),
upd_shards AS (
    UPDATE varde.singular_shard ss
    SET node_id     = ?,
        lease_until = (SELECT ts.wall_now FROM ts) + interval '15 seconds',
        epoch       = ss.epoch + 1
    FROM locked_shards ls
    WHERE ss.topic_id = ls.topic_id
      AND ss.lane_shard = ls.lane_shard
    RETURNING ls.off, ss.lane_shard
)
SELECT
    c.ordering,
    c.can_claim,
    ts.tx_now,
    COALESCE((SELECT array_agg(us.lane_shard ORDER BY us.off) FROM upd_shards us), '{}'::smallint[]) AS shards,
    COALESCE((SELECT max(us.off) FROM upd_shards us), -1) AS last_off,
    c.lane_blocking
FROM ctx c, ts
