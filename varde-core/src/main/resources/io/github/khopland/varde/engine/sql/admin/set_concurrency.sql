UPDATE varde.topic t
SET concurrency = jsonb_strip_nulls(jsonb_build_object(
    'per_node', :per_node::int, 'cluster', :cluster::int,
    'updated_at', to_char(:now AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), 'updated_by', :updated_by::text))
WHERE t.name = :topic::text
RETURNING t.name, {{> admin/concurrency_columns}}
