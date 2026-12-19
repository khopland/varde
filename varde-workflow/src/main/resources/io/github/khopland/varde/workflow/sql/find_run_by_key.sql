SELECT id, workflow_name, business_key FROM varde.workflow_run
 WHERE workflow_name = ? AND business_key = ?
 ORDER BY created_at DESC
 LIMIT 1
