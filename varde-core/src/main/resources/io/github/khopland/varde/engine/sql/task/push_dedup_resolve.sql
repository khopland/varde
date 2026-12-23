-- A dedup key is also taken while a finished task's window is open. The push cannot see a task that finished while it
-- ran, so this looks again, removes what the push inserted for such a key, and reports the task that holds each key.
WITH key AS (
    SELECT DISTINCT k.dedup_key COLLATE "C" AS dedup_key FROM unnest(:dedup_keys::text[]) AS k(dedup_key)
),
mine AS (
    SELECT unnest(current_setting('varde.pushed')::bigint[]) AS task_id
),
taken AS MATERIALIZED (
    SELECT w.dedup_key, h.task_id
    FROM (SELECT DISTINCT k.dedup_key COLLATE "C" AS dedup_key FROM unnest(:window_keys::text[]) AS k(dedup_key)) w
    CROSS JOIN LATERAL (
        SELECT o.task_id
        FROM varde.task_outcome o
        WHERE o.topic_id = :topic::int AND o.dedup_until > :now AND o.dedup_key = w.dedup_key
        ORDER BY o.dedup_until DESC
        LIMIT 1
    ) h
),
undone AS (
    DELETE FROM varde.run_queue q
    USING taken k
    WHERE q.topic_id = :topic::int AND q.dedup_key = k.dedup_key AND q.task_id IN (SELECT m.task_id FROM mine m)
)
SELECT k.dedup_key, COALESCE(x.task_id, q.task_id, 0) AS task_id,
       x.task_id IS NULL AND q.task_id IN (SELECT m.task_id FROM mine m) AS inserted
FROM key k
LEFT JOIN varde.run_queue q ON q.topic_id = :topic::int AND q.dedup_key = k.dedup_key
-- A queued task with the key that this push did not insert keeps it
LEFT JOIN taken x ON x.dedup_key = k.dedup_key AND (q.task_id IS NULL OR q.task_id IN (SELECT m.task_id FROM mine m))
