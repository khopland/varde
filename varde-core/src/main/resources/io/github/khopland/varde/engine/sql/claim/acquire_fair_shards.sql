WITH ts AS MATERIALIZED (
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
renew_lock AS MATERIALIZED (
    SELECT ss.topic_id, ss.lane_shard
    FROM varde.singular_shard ss, ts
    WHERE ss.topic_id = ?
      AND ss.node_id = ?
      AND ss.lease_until > ts.wall_now
    ORDER BY ss.lane_shard ASC
    FOR UPDATE OF ss
),
renewed AS (
    UPDATE varde.singular_shard ss
    SET lease_until = (SELECT ts.wall_now FROM ts) + (?::int * interval '1 second'),
        -- The caller passes the epoch it trusts per shard (-1 for none). Extending such a lease activates
        -- nothing, so it keeps the epoch and the node's own in-flight claims stay valid. Any other shard
        -- may have a statement still running on it, which the new epoch fences.
        epoch       = ss.epoch + CASE WHEN ss.epoch = (?::bigint[])[ss.lane_shard + 1] THEN 0 ELSE 1 END
    FROM renew_lock rl
    WHERE ss.topic_id = rl.topic_id
      AND ss.lane_shard = rl.lane_shard
    RETURNING ss.lane_shard, ss.epoch
),
candidates AS (
    SELECT ss.topic_id, ss.lane_shard
    FROM varde.singular_shard ss
    JOIN varde.topic t ON t.id = ss.topic_id
    CROSS JOIN ts
    WHERE ss.topic_id = ?
      AND ss.lane_shard <> ALL (ARRAY(SELECT rl.lane_shard FROM renew_lock rl))
      AND (
          ss.node_id IS NULL
          OR ss.lease_until <= ts.wall_now
          -- Steal only for a key that can run now: one of the shard's first ready keys below its limit. A key at its
          -- limit cannot, so taking its shard would win nothing and only fence the node that is working on it.
          OR (?::boolean AND ss.node_id <> ? AND EXISTS (
              SELECT 1
              FROM (
                  WITH RECURSIVE ready_keys(fairness_key) AS (
                      (SELECT q.fairness_key
                       FROM varde.run_queue q
                       WHERE q.topic_id = ss.topic_id
                         AND q.lane_shard = ss.lane_shard
                         AND q.state = 0
                         AND q.fairness_key IS NOT NULL
                       ORDER BY q.fairness_key
                       LIMIT 1)
                      UNION ALL
                      SELECT (SELECT q.fairness_key
                              FROM varde.run_queue q
                              WHERE q.topic_id = ss.topic_id
                                AND q.lane_shard = ss.lane_shard
                                AND q.state = 0
                                AND q.fairness_key IS NOT NULL
                                AND q.fairness_key > rk.fairness_key
                              ORDER BY q.fairness_key
                              LIMIT 1)
                      FROM ready_keys rk
                      WHERE rk.fairness_key IS NOT NULL
                  )
                  SELECT rk.fairness_key FROM ready_keys rk WHERE rk.fairness_key IS NOT NULL LIMIT 8
              ) k
              WHERE t.max_concurrency_per_key IS NULL
                 OR (SELECT count(*)
                     FROM varde.run_queue a
                     WHERE a.topic_id = ss.topic_id
                       AND a.lane_shard = ss.lane_shard
                       AND a.fairness_key = k.fairness_key
                       AND a.state = 1
                       AND a.fairness_key IS NOT NULL) < t.max_concurrency_per_key
          ))
      )
    ORDER BY
        (ss.node_id IS NOT NULL AND ss.lease_until > ts.wall_now) ASC,
        (NOT EXISTS (
            SELECT 1 FROM varde.run_queue q
            WHERE q.topic_id = ss.topic_id
              AND q.lane_shard = ss.lane_shard
              AND q.state = 0
              AND q.fairness_key IS NOT NULL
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
        lease_until = (SELECT ts.wall_now FROM ts) + (?::int * interval '1 second'),
        epoch       = ss.epoch + 1
    FROM candidates c
    WHERE ss.topic_id = c.topic_id
      AND ss.lane_shard = c.lane_shard
    RETURNING ss.lane_shard, ss.epoch
),
all_owned AS (
    SELECT lane_shard, epoch FROM renewed
    UNION ALL
    SELECT lane_shard, epoch FROM claimed
)
SELECT
    COALESCE((SELECT array_agg(ao.lane_shard ORDER BY ao.lane_shard) FROM all_owned ao), '{}'::smallint[]) AS shards,
    COALESCE((SELECT array_agg(ao.epoch      ORDER BY ao.lane_shard) FROM all_owned ao), '{}'::bigint[])   AS epochs,
    (SELECT count(*)::int FROM varde.singular_shard WHERE topic_id = ?) AS total_shards
