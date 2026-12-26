SELECT id, workflow_name, business_key, parent_run_id, parent_workflow, version, starts_at, input_type, input, headers,
       revision, generation, status, failures, cancel_requested, cancel_reason, error, journal,
       part1, part2, part3, part4, part5, part6
  FROM varde.workflow_run
 WHERE id = ANY(:ids::uuid[])
