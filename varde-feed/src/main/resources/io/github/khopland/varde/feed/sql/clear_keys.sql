-- Forgets the keys of a run of one partition or, without one, of all. The lasting keys too, if asked.
DELETE FROM varde.feed_seen_key k
USING varde.feed p
WHERE p.feed_name = :feed::text AND (p.partition_name = :partition::text OR :partition::text IS NULL)
  AND k.scope = ANY (ARRAY[-p.id, CASE WHEN :all::boolean THEN p.id END])
