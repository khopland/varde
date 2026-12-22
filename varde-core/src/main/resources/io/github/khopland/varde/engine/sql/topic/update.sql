-- realigned_at makes the housekeeper give the topic's queued tasks the columns that the new options need
UPDATE varde.topic t
SET settings = :settings::jsonb, settings_version = :version::int,
    realigned_at = CASE WHEN COALESCE(t.settings ->> 'ordering', 'FIFO') <> :settings::jsonb ->> 'ordering'
                          OR COALESCE(t.settings ->> 'replaceable', 'false') <> :settings::jsonb ->> 'replaceable'
                        THEN :now ELSE t.realigned_at END,
    paused_at = CASE WHEN t.settings_version IS NULL AND :paused::boolean THEN COALESCE(t.paused_at, :now) ELSE t.paused_at END,
    paused_reason = CASE WHEN t.settings_version IS NULL AND :paused::boolean AND t.paused_at IS NULL THEN 'Started paused'
                         ELSE t.paused_reason END
WHERE t.id = :topic::int
