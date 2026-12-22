SELECT EXISTS (
    SELECT 1
    FROM varde.topic t
    JOIN varde.run_queue q ON q.topic_id = t.id AND q.stage = 0 AND q.node_id IS NULL
    WHERE t.name = :topic::text
      AND (t.ordering <> 1 OR NOT EXISTS (
          SELECT 1 FROM varde.run_queue b
          WHERE b.topic_id = t.id AND b.lane_key = q.lane_key AND b.lane_slot IS NOT NULL
            AND (b.stage = 1 OR (b.stage = 3 AND t.lane_blocking = 2)
                 OR (b.stage = 2 AND (b.priority > q.priority OR (b.priority = q.priority AND b.task_id < q.task_id))))))
      AND (t.lane_blocking = 0 OR NOT EXISTS (
          SELECT 1 FROM varde.task_outcome d
          WHERE d.topic_id = t.id AND d.identifier = q.identifier AND d.outcome = 6)))
