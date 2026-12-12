SELECT ordering, block_lane_on_dead_letter,
       retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
       retry_max_attempts, retry_budget_ms, settings_version, %s, name
FROM varde.topic
WHERE name = ANY(?::text[])
