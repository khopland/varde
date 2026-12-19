UPDATE varde.workflow_run SET status = 7, error_json = ?::jsonb, updated_at = ? WHERE id = ? AND activation = ?
