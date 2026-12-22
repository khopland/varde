UPDATE varde.topic t
SET rate_limit = NULL
WHERE t.name = :topic::text AND t.rate_limit IS NOT NULL
  AND (:revision::bigint IS NULL OR (t.rate_limit ->> 'revision')::bigint = :revision::bigint)
