DELETE FROM varde.rate_limit_bucket b
WHERE right(b.bucket_key, length(?::text) + 1) = ':' || ?::text
