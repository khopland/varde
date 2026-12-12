DELETE FROM varde.task_body b
USING unnest(?::bigint[], ?::timestamptz[]) AS u(id, created_at)
WHERE b.created_at = u.created_at AND b.id = u.id
