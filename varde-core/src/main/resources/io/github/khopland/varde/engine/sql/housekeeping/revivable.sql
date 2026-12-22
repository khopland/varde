-- Dead letters that are old enough for their topic's auto-revive and have revives left, unless the topic is paused
SELECT f.task_id
FROM varde.topic t
CROSS JOIN LATERAL (
    SELECT o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = t.id AND o.outcome = 6
      AND o.completed_at <= :now - interval '1 millisecond' * (t.settings ->> 'dead_letter_auto_revive_ms')::bigint
      AND COALESCE((o.system_meta ->> 'auto_revives')::int, 0) < COALESCE((t.settings ->> 'dead_letter_max_revives')::int, 2147483647)
    ORDER BY o.completed_at
    LIMIT :limit::int
    FOR UPDATE SKIP LOCKED
) f
WHERE t.settings ->> 'dead_letter_auto_revive_ms' IS NOT NULL AND t.paused_at IS NULL
