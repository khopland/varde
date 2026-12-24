-- Goes through the keys of a partition in order, some at a time, and deletes those not seen for long. No index on seen_at
-- is needed for that, which each new key would pay for. By ctid, as a join could read the whole table, and scope + 0, as
-- the index would find all keys of the partition. The limit is a subselect, so that Postgres doesn't know it: if it is above
-- the few keys that old statistics promise, Postgres reads and sorts all of them. A key that was seen in the meantime
-- stays, because seen_at is checked again once its row is locked.
WITH visited AS MATERIALIZED (
    SELECT k.ctid AS id, k.dedup_key, k.seen_at
    FROM varde.feed_seen_key k
    WHERE k.scope = :scope::bigint AND k.dedup_key > :after::text COLLATE "C"
    ORDER BY k.dedup_key
    LIMIT (SELECT :limit::int)
),
gone AS (
    DELETE FROM varde.feed_seen_key k
    WHERE k.ctid = ANY (ARRAY(SELECT v.id FROM visited v WHERE v.seen_at < :now - interval '1 microsecond' * :retention_us::bigint))
      AND k.scope + 0 = :scope::bigint
      AND k.seen_at < :now - interval '1 microsecond' * :retention_us::bigint
)
SELECT max(v.dedup_key) AS last_key FROM visited v HAVING count(*) = :limit::int
