SELECT t.name, {{> admin/rate_limit_columns}}
FROM varde.topic t
WHERE t.rate_limit IS NOT NULL AND (:topic::text IS NULL OR t.name = :topic::text)
ORDER BY t.name
