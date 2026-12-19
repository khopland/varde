SELECT id FROM varde.flow_run
 WHERE workflow_name = ? AND business_key = ?
   AND (status IN {{open_statuses}} OR uniqueness_mode = 0 OR unique_until > ?)
 ORDER BY created_at DESC
 LIMIT 1
