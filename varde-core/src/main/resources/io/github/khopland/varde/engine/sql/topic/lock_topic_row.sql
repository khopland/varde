SELECT id, ordering,
       retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
       retry_max_attempts, retry_budget_ms, settings_version, %s
FROM varde.topic
WHERE name = ?
FOR UPDATE
