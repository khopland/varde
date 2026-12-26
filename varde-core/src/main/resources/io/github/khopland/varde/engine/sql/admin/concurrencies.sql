SELECT t.name, {{> admin/concurrency_columns}}
FROM varde.topic t
WHERE t.concurrency IS NOT NULL AND (:topic::text IS NULL OR t.name = :topic::text)
ORDER BY t.name
