-- Removes finished tasks that their topic no longer retains, and dedup windows that ended (outcome 0)
WITH doomed AS MATERIALIZED (
    SELECT o.task_id
    FROM varde.topic t
    CROSS JOIN LATERAL unnest(0 || t.retention) WITH ORDINALITY AS r(days, ord)
    CROSS JOIN LATERAL (
        SELECT f.task_id
        FROM varde.task_outcome f
        WHERE f.topic_id = t.id AND f.outcome = r.ord - 1
          AND f.completed_at <= :now - r.days * interval '1 day'
          AND (f.dedup_until IS NULL OR f.dedup_until <= :now)
        ORDER BY f.completed_at
        LIMIT :limit::int
        FOR UPDATE SKIP LOCKED
    ) o
    WHERE r.days IS NOT NULL
    LIMIT :limit::int
)
DELETE FROM varde.task_outcome o
USING varde.topic t
WHERE o.task_id = ANY (ARRAY(SELECT d.task_id FROM doomed d)) AND t.id = o.topic_id
RETURNING o.task_id, o.outcome, t.name AS topic, :now - COALESCE(t.retention[o.outcome], 0) * interval '1 day' AS cutoff
