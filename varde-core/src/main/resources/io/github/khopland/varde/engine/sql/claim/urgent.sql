-- The keys of the most urgent prioritized tasks, which go before the walk over all keys
urgent AS MATERIALIZED (
    SELECT DISTINCT ON (u.lane_key) u.lane_key, u.tid, u.priority, u.task_id
    FROM (SELECT q.lane_key, q.ctid AS tid, q.priority, q.task_id
          FROM varde.run_queue q
          WHERE (SELECT true FROM ctx)
            AND q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL AND q.priority > 0 {{after}}
          ORDER BY q.priority DESC, q.task_id
          LIMIT 4 * :limit::int) u
    ORDER BY u.lane_key, u.priority DESC, u.task_id
)
