UPDATE varde.canary_revive
SET state                = ?,
    canary_task_id       = ?,
    lease_until          = ?,
    cooldown_until       = ?,
    consecutive_failures = ?,
    current_rate         = ?,
    updated_at           = ?
WHERE topic = ? AND owner_node_id = ?
