(t.concurrency ->> 'per_node')::int AS per_node,
    (t.concurrency ->> 'updated_at')::timestamptz AS updated_at, t.concurrency ->> 'updated_by' AS updated_by
