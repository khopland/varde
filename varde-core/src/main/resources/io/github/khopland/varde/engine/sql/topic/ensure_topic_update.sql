UPDATE varde.topic
SET ordering                  = ?,
    block_lane_on_dead_letter = ?,
    retry_initial_ms          = ?,
    retry_multiplier          = ?,
    retry_max_ms              = ?,
    retry_jitter              = ?,
    retry_max_attempts        = ?,
    retry_budget_ms           = ?,
    succeeded_retention_days  = ?,
    filtered_retention_days   = ?,
    cancelled_retention_days  = ?,
    expired_retention_days    = ?,
    discarded_retention_days  = ?,
    dead_letter_retention_days = ?,
    settings_version          = ?
WHERE id = ?
