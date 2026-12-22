-- Returns the keys nobody claimed before. One that was seen already is noted as seen now, but not each time.
WITH claimed AS (
    INSERT INTO varde.feed_seen_key AS k (scope, seen_at, dedup_key)
    SELECT :scope::bigint, :now, u.dedup_key
    FROM unnest(:keys::text[]) AS u(dedup_key)
    ORDER BY u.dedup_key COLLATE "C"
    ON CONFLICT (scope, dedup_key) DO UPDATE SET seen_at = EXCLUDED.seen_at
    WHERE k.seen_at < :now - interval '1 microsecond' * :refresh_us::bigint
    RETURNING k.dedup_key, k.xmax = 0 AS new
)
SELECT c.dedup_key FROM claimed c WHERE c.new
