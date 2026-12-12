SELECT id, created_at, finished_at, result,
       CASE result
           WHEN 1 THEN on_completed
           WHEN 2 THEN on_exhausted
           WHEN 3 THEN on_discarded
           WHEN 4 THEN on_cancelled
       END AS callback,
       total, pending, succeeded, filtered, cancelled, expired, discarded, dead_lettered
FROM varde.batch
WHERE id = ?
