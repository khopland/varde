SELECT name, ordering, block_lane_on_dead_letter, paused_at, %s
FROM varde.topic
ORDER BY name ASC
