UPDATE varde.topic t
SET rate_limit = jsonb_strip_nulls(jsonb_build_object(
    'permits', :permits::int, 'per_ms', :per_ms::bigint, 'burst', :burst::int,
    'updated_at', to_char(:now AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), 'updated_by', :updated_by::text,
    'revision', COALESCE((t.rate_limit ->> 'revision')::bigint, 0) + 1))
WHERE t.name = :topic::text
  AND (:revision::bigint IS NULL OR COALESCE((t.rate_limit ->> 'revision')::bigint, 0) = :revision::bigint)
RETURNING t.name, {{> admin/rate_limit_columns}}
