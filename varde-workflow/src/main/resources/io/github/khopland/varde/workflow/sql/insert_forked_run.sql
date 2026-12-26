INSERT INTO varde.workflow_run (id, workflow_name, business_key, key_window_ms, parent_run_id, parent_workflow,
       cancel_with_parent, version, starts_at, input_type, input, updated_at, part1, headers)
VALUES (:id::uuid, :workflow::text, :key::text, :key_window::bigint, NULL, NULL,
        false, :version::int, NULL, :input_type::text, :input::bytea, :created_at::timestamptz, :chunk::bytea, :headers::jsonb)
