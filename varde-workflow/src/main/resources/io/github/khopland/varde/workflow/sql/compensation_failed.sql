UPDATE varde.workflow_run SET status = 8, error_json = ?::jsonb, updated_at = ? WHERE id = ? AND activation = ?
