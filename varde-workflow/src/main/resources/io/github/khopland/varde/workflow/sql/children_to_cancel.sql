SELECT id, workflow_name
  FROM varde.workflow_run
 WHERE parent_run_id = :id::uuid AND cancel_with_parent AND outcome IS NULL
