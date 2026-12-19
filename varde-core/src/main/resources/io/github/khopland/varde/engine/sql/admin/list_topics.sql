SELECT name, ordering, paused_at, %s, paused_reason, paused_by,
       dead_letter_auto_revive_ms, dead_letter_max_revives, lane_blocking
FROM varde.topic
ORDER BY name ASC
