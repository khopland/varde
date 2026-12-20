DELETE FROM varde.task_batch b
WHERE b.ctid = ANY (ARRAY(
    SELECT x.ctid
    FROM varde.task_batch x
    WHERE x.state IN (2, 3)
      AND x.completed_at <= now() + (?::bigint * interval '1 microsecond') - (?::bigint * interval '1 microsecond')
    ORDER BY x.completed_at
    LIMIT ?
    FOR UPDATE SKIP LOCKED
))
