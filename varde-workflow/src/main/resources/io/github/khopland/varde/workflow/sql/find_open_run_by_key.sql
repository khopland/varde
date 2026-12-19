SELECT id FROM varde.workflow_run
 WHERE workflow_name = ? AND business_key = ? AND status IN {{open_statuses}}
 ORDER BY created_at DESC
 LIMIT 1
