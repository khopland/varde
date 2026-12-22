UPDATE varde.topic
SET paused_at = :now, paused_reason = :reason::text, paused_by = :by::text
WHERE name = :topic::text AND paused_at IS NULL
