SELECT t.name,
       COALESCE(q.ready, 0)                                  AS ready,
       COALESCE(q.active, 0)                                 AS active,
       COALESCE(q.scheduled, 0)                              AS scheduled,
       COALESCE(d.dead_letter, 0)                            AS dead_letter,
       COALESCE(q.failing, 0) + COALESCE(d.dead_letter, 0)   AS failing,
       q.oldest_ready_at,
       LEAST(q.oldest_failing_at, d.oldest_dead_at)          AS oldest_failing_at,
       now() + (? * interval '1 microsecond')                AS taken_at,
       COALESCE(q.suspended, 0)                              AS suspended
FROM varde.topic t
LEFT JOIN (
    SELECT topic_id,
           count(*) FILTER (WHERE state = 0)                 AS ready,
           count(*) FILTER (WHERE state = 1)                 AS active,
           count(*) FILTER (WHERE state = 2)                 AS scheduled,
           count(*) FILTER (WHERE state = 3)                 AS suspended,
           count(*) FILTER (WHERE failures > 0)              AS failing,
           min(created_at) FILTER (WHERE state = 0)          AS oldest_ready_at,
           min(first_failed_at) FILTER (WHERE failures > 0)  AS oldest_failing_at
    FROM varde.run_queue
    GROUP BY topic_id
) q ON q.topic_id = t.id
LEFT JOIN (
    SELECT topic_id,
           count(*)      AS dead_letter,
           min(dead_at)  AS oldest_dead_at
    FROM varde.dead_letter
    GROUP BY topic_id
) d ON d.topic_id = t.id
ORDER BY t.name ASC
