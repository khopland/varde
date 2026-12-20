WITH ended AS (
    SELECT w.ctid AS tid
    FROM varde.dedup_window w
    WHERE w.expires_at <= now() + (?::bigint * interval '1 microsecond')
    ORDER BY w.expires_at
    LIMIT ?
    FOR UPDATE SKIP LOCKED
)
DELETE FROM varde.dedup_window w
WHERE w.ctid = ANY (ARRAY(SELECT e.tid FROM ended e))
