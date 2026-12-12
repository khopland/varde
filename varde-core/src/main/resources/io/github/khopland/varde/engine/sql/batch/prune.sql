DELETE FROM varde.batch b
WHERE b.id IN (
    SELECT x.id
    FROM varde.batch x
    WHERE x.finished_at IS NOT NULL
      AND x.finished_at < now() - make_interval(
          days => COALESCE((SELECT max(t.succeeded_retention_days) FROM varde.topic t), 7))
    ORDER BY x.finished_at
    LIMIT ?
)
