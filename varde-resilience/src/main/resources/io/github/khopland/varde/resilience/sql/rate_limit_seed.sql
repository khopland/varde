INSERT INTO varde.rate_limit_bucket (bucket_key, tokens, refilled_at, last_granted)
VALUES (?, ?, now() + (?::bigint * interval '1 microsecond'), 0)
ON CONFLICT (bucket_key) DO NOTHING
