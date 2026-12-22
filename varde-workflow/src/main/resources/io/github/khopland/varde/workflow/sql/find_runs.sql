SELECT id, workflow_name, business_key, parent_run_id, version, revision, generation, status, failures, updated_at,
       expires_at, cancel_requested, cancel_reason, error, output_type, output, outcome
  FROM varde.workflow_run
 WHERE {{filter}}
