(t.rate_limit ->> 'permits')::int AS permits, (t.rate_limit ->> 'per_ms')::bigint AS per_ms,
    (t.rate_limit ->> 'burst')::int AS burst, (t.rate_limit ->> 'updated_at')::timestamptz AS updated_at,
    t.rate_limit ->> 'updated_by' AS updated_by, (t.rate_limit ->> 'revision')::bigint AS revision
