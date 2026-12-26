UPDATE varde.canary_revive
SET state          = ?,
    canary_task_id = NULL,
    owner_node_id  = NULL,
    lease_until    = NULL,
    cooldown_until = ?,
    consecutive_failures = ?,
    current_rate   = NULL,
    updated_at     = ?
WHERE topic = ? AND owner_node_id = ?
