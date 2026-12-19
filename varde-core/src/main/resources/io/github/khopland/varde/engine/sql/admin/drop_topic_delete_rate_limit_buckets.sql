-- A per-topic bucket of a cluster-wide RateLimit is keyed '<limit name>:<topic>'. A key of another topic that
-- happens to end the same way (topic names may hold ':') is only reseeded full on its next claim.
DELETE FROM varde.rate_limit_bucket WHERE right(bucket_key, length(?) + 1) = ':' || ?
