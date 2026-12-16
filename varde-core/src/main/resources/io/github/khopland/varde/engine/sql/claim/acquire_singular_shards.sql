WITH ts AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
),
live AS (
    SELECT GREATEST(1, count(*)::int) AS node_count
    FROM varde.node n, ts
    WHERE n.stopped_at IS NULL
      AND n.expires_at > ts.wall_now
),
target AS (
    SELECT ((64 + l.node_count - 1) / l.node_count)::int AS share
    FROM live l
),
renewed AS (
    UPDATE varde.singular_shard ss
    SET lease_until = (SELECT ts.wall_now FROM ts) + (?::int * interval '1 second')
    WHERE ss.topic_id = ?
      AND ss.node_id = ?
      AND ss.lease_until > (SELECT ts.wall_now FROM ts)
    RETURNING ss.lane_shard
),
candidates AS (
    SELECT ss.ctid AS tid, ss.lane_shard
    FROM varde.singular_shard ss, ts
    WHERE ss.topic_id = ?
      AND (
          ss.node_id IS NULL
          OR ss.lease_until <= ts.wall_now
          OR (?::boolean AND ss.node_id <> ? AND EXISTS (
              SELECT 1 FROM varde.run_queue q
              WHERE q.topic_id = ss.topic_id
                AND q.lane_shard = ss.lane_shard
                AND q.state = 0
                AND q.lane_shard IS NOT NULL
              LIMIT 1
          ))
      )
    ORDER BY
        (ss.node_id IS NOT NULL AND ss.lease_until > ts.wall_now) ASC,
        (NOT EXISTS (
            SELECT 1 FROM varde.run_queue q
            WHERE q.topic_id = ss.topic_id
              AND q.lane_shard = ss.lane_shard
              AND q.state = 0
              AND q.lane_shard IS NOT NULL
            LIMIT 1
        )) ASC,
        ((ss.lane_shard - ? + 64) & 63) ASC
    LIMIT GREATEST(
        CASE WHEN ?::boolean THEN 4 ELSE 0 END,
        (SELECT tg.share FROM target tg) - (SELECT count(*)::int FROM renewed)
    )
    FOR UPDATE OF ss SKIP LOCKED
),
claimed AS (
    UPDATE varde.singular_shard ss
    SET node_id     = ?,
        lease_until = (SELECT ts.wall_now FROM ts) + (?::int * interval '1 second')
    WHERE ss.ctid = ANY (ARRAY(SELECT c.tid FROM candidates c))
    RETURNING ss.lane_shard
)
SELECT
    COALESCE((SELECT bit_or(1::bigint << u.s) FROM (
        SELECT lane_shard AS s FROM renewed
        UNION ALL
        SELECT lane_shard AS s FROM claimed
    ) u), 0::bigint) AS owned_mask,
    (SELECT count(*)::int FROM varde.singular_shard WHERE topic_id = ?) AS total_shards
