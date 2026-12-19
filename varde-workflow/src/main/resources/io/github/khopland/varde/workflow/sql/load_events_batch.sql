SELECT e.run_id, e.step_path, e.ordinal, e.kind, e.name, e.status, e.attempt,
       e.value_type, e.content_type, e.payload, e.slots_json::text AS slots_json,
       e.error_json->>'type' AS error_type, e.error_json->>'message' AS error_message,
       e.error_json->>'stackTrace' AS error_stack
  FROM varde.workflow_event e
  JOIN unnest(?::uuid[], ?::integer[]) AS r(run_id, generation)
    ON e.run_id = r.run_id AND e.generation = r.generation
 ORDER BY e.run_id, e.ordinal ASC
