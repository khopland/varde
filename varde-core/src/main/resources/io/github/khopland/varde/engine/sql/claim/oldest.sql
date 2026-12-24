-- The oldest ready task after :after
SELECT (SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL AND q.task_id > :after::bigint
        ORDER BY q.task_id
        LIMIT 1) AS task_id,
       {{> claim/took}}
