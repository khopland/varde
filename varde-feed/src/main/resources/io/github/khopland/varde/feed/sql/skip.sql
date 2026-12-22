-- Allows failing entries to be rejected, or takes one of those allowed if there is one
UPDATE varde.feed p
SET skip_failing = p.skip_failing + :count::int
WHERE p.feed_name = :feed::text AND p.partition_name = '' AND p.skip_failing + :count::int >= 0
