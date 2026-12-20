WITH ts AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
),
locked_shards AS MATERIALIZED (
    SELECT g.o AS off, ss.topic_id, ss.lane_shard
    FROM generate_series(?, 63) AS g(o)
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
    COALESCE((SELECT array_agg(us.lane_shard ORDER BY us.off) FROM upd_shards us), '{}'::smallint[]) AS shards,
    COALESCE((SELECT max(us.off) FROM upd_shards us), -1) AS last_off
