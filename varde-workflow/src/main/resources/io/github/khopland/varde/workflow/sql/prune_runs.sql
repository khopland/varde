WITH expired AS (
    SELECT id FROM varde.workflow_run
     WHERE outcome IN (3, 4, 5, 6) AND expires_at <= :at::timestamptz
     LIMIT :limit::int
       FOR UPDATE SKIP LOCKED
)
DELETE FROM varde.workflow_run WHERE id = ANY(ARRAY(SELECT id FROM expired))
