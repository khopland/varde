UPDATE varde.topic t
SET concurrency = NULL
WHERE t.name = :topic::text AND t.concurrency IS NOT NULL
