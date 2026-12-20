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
          -- Steal only for a key that can run now. Ready tasks behind a running, dead-lettered, or
          -- suspended one of the same key (according to lane_blocking) cannot, so taking their shard
          -- would win nothing and only fence the node that is working on it. Cap the probe to the
          -- top 64 ready rows so a hot busy key with a deep backlog cannot cause an unbounded scan.
          OR (?::boolean AND ss.node_id <> ? AND EXISTS (
              SELECT 1
              FROM (
                  SELECT q.topic_id, q.lane_shard, q.identifier
                  FROM varde.run_queue q
                  WHERE q.topic_id = ss.topic_id
                    AND q.lane_shard = ss.lane_shard
                    AND q.state = 0
                    AND q.lane_shard IS NOT NULL
                    AND q.fairness_key IS NULL
                  ORDER BY q.priority DESC, q.task_id ASC
                  LIMIT 64
              ) q
              WHERE NOT EXISTS (
                  SELECT 1 FROM varde.run_queue a
                  WHERE a.topic_id = q.topic_id
                    AND a.lane_shard = q.lane_shard
                    AND a.state = 1
                    AND a.lane_shard IS NOT NULL
                    AND a.fairness_key IS NULL
                    AND a.identifier = q.identifier
              )
              AND NOT EXISTS (
                  SELECT 1 FROM varde.dead_letter d
                  WHERE t.lane_blocking >= 1
                    AND d.topic_id = q.topic_id
                    AND d.identifier = q.identifier
              )
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue s
                  WHERE t.lane_blocking >= 2
                    AND s.topic_id = q.topic_id
                    AND s.lane_shard = q.lane_shard
                    AND s.state = 3
                    AND s.lane_shard IS NOT NULL
                    AND s.fairness_key IS NULL
                    AND s.identifier = q.identifier
              )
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
              AND q.fairness_key IS NULL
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
