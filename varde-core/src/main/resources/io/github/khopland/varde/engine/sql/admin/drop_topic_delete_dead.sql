WITH dl AS (
    DELETE FROM varde.dead_letter WHERE topic_id = ?
    RETURNING task_id, created_at
),
body AS (
    DELETE FROM varde.task_body b
    USING dl
    WHERE b.created_at = dl.created_at AND b.id = dl.task_id
)
SELECT count(*) FROM dl
