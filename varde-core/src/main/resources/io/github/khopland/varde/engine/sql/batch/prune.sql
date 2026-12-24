DELETE FROM varde.task_batch b
WHERE b.batch_id = ANY (ARRAY(
    SELECT x.batch_id
    FROM varde.task_batch x
    WHERE x.state IN (2, 3) AND x.completed_at <= :now - interval '1 microsecond' * :retention::bigint
    ORDER BY x.completed_at
    LIMIT (SELECT :limit::int)
    FOR UPDATE SKIP LOCKED
))
