(t.concurrency ->> 'per_node')::int AS per_node,
    (t.concurrency ->> 'global_max')::int AS global_max,
    (t.concurrency ->> 'batch_size')::int AS batch_size,
    (t.concurrency ->> 'updated_at')::timestamptz AS updated_at, t.concurrency ->> 'updated_by' AS updated_by
