INSERT INTO varde.workflow_run (id, workflow_name, business_key, key_window_ms, parent_run_id, parent_workflow,
       cancel_with_parent, version, starts_at, input_type, input, updated_at, headers)
SELECT r.id, r.workflow, r.key, r.key_window, r.parent, r.parent_workflow, r.cancel_with_parent, r.version, r.starts_at,
       r.input_type, r.input, r.created_at, r.headers::jsonb
  FROM unnest(:ids::uuid[], :workflows::text[], :keys::text[], :key_windows::bigint[], :parents::uuid[],
              :parent_workflows::text[], :cancel_with_parent::boolean[], :versions::int[], :starts_at::timestamptz[],
              :input_types::text[], :inputs::bytea[], :created_at::timestamptz[], :headers::text[])
       AS r (id, workflow, key, key_window, parent, parent_workflow, cancel_with_parent, version, starts_at, input_type,
             input, created_at, headers)
{{conflict}}
