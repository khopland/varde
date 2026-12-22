INSERT INTO varde.feed AS p (feed_name, partition_name, paused_at, paused_reason, paused_by)
VALUES (:feed::text, :partition::text, CASE WHEN :paused::boolean THEN :now END, :reason::text, :by::text)
ON CONFLICT (feed_name, partition_name) DO UPDATE
SET paused_at = EXCLUDED.paused_at, paused_reason = EXCLUDED.paused_reason, paused_by = EXCLUDED.paused_by,
    version = p.version + 1
