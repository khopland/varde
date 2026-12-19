WITH doomed AS (
    SELECT id
      FROM varde.flow_run
     WHERE expires_at IS NOT NULL AND expires_at <= ?
     ORDER BY expires_at
     LIMIT ?
       FOR UPDATE SKIP LOCKED
)
DELETE FROM varde.flow_run r
 USING doomed
 WHERE r.id = doomed.id
