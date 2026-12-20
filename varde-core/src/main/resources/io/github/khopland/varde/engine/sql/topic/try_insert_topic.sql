INSERT INTO varde.topic (
    name, ordering,
    retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
    retry_max_attempts, retry_budget_ms, %s,
    settings_version, created_at, paused_at, paused_reason
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (name) DO NOTHING
RETURNING id
