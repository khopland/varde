              -- Ready tasks behind a running, dead-lettered, or suspended one of the same key (according to
              -- lane_blocking) cannot run. Cap the probe to the top 64 ready rows so a hot busy key with a
              -- deep backlog cannot cause an unbounded scan.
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
