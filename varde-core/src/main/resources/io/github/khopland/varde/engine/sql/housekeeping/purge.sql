-- Removes finished tasks that their topic no longer retains, and dedup windows that ended (outcome 0). Counts 100 years at
-- most: a time before Postgres can count from fails the statement, and with it the purge of every topic
WITH doomed AS MATERIALIZED (
    SELECT o.place
    FROM varde.topic t
    CROSS JOIN LATERAL unnest(0 || t.retention) WITH ORDINALITY AS r(days, ord)
    CROSS JOIN LATERAL (
        SELECT f.ctid AS place
        FROM varde.task_outcome f
        WHERE f.topic_id = t.id AND f.outcome = r.ord - 1
          AND f.completed_at <= :now - LEAST(r.days, 36500) * interval '1 day'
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
-- By place, since another index than the primary key ends with task_id, and Postgres could read all of that
WHERE o.ctid = ANY (ARRAY(SELECT d.place FROM doomed d)) AND t.id = o.topic_id
RETURNING o.task_id, o.outcome, t.name AS topic, :now - LEAST(COALESCE(t.retention[o.outcome], 0), 36500) * interval '1 day' AS cutoff
