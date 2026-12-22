              -- One of the shard's first ready keys below its limit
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
