          AND NOT EXISTS (
              SELECT 1 FROM varde.dead_letter d
              WHERE d.topic_id = ?
                AND d.identifier = q.identifier
          )
          AND NOT EXISTS (
              SELECT 1 FROM varde.run_queue s
              WHERE s.topic_id = ?
                AND s.lane_shard = o.lane_shard
                AND s.state = 3
                AND s.lane_shard IS NOT NULL
                AND s.fairness_key IS NULL
                AND s.identifier = q.identifier
          )
