-- A per-topic bucket of a cluster-wide RateLimit is keyed '<limit name>:<topic>'. A key of another topic that
-- happens to end the same way (topic names may hold ':') is only reseeded full on its next claim.
DELETE FROM varde.rate_limit_bucket b
WHERE right(b.bucket_key, length(:topic::text) + 1) = ':' || :topic::text
