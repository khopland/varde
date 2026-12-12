INSERT INTO varde.topic (
    name, ordering, block_lane_on_dead_letter,
    retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
    retry_max_attempts, retry_budget_ms, %s,
    settings_version, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (name) DO NOTHING
RETURNING id
