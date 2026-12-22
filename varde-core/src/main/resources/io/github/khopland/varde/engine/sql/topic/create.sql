INSERT INTO varde.topic (name, settings, settings_version, created_at, paused_at, paused_reason)
VALUES (:name::text, COALESCE(:settings::jsonb, '{}'), :version::int, :now,
        CASE WHEN :paused::boolean THEN :now END, CASE WHEN :paused::boolean THEN 'Started paused' END)
ON CONFLICT (name) DO NOTHING
