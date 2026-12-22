UPDATE varde.topic
SET paused_at = NULL, paused_reason = NULL, paused_by = NULL
WHERE name = :topic::text AND paused_at IS NOT NULL
RETURNING id
