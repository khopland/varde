-- The id is random for the same reason as that of a node: whoever still knows a topic that a failover lost would push to the
-- one that got its id
INSERT INTO varde.topic (id, name, settings, settings_version, created_at, paused_at, paused_reason)
VALUES (1 + floor(random() * 2147483646)::int, :name::text, COALESCE(:settings::jsonb, '{}'), :version::int, :now,
        CASE WHEN :paused::boolean THEN :now END, CASE WHEN :paused::boolean THEN 'Started paused' END)
ON CONFLICT DO NOTHING
