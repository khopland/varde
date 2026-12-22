-- Pauses or resumes a feed ('') or one of its partitions. A poll that is under way can't commit over the new version.
UPDATE varde.feed
SET paused_at = CASE WHEN :paused::boolean THEN :now END, paused_reason = :reason::text, paused_by = :by::text,
    version = version + 1
WHERE feed_name = :feed::text AND partition_name = :partition::text AND replay_of IS NULL AND feed_name NOT LIKE '~%'
