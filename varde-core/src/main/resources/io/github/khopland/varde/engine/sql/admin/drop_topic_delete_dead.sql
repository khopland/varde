WITH dl AS (
    DELETE FROM varde.dead_letter WHERE topic_id = ?
    RETURNING 1
)
SELECT count(*) FROM dl
