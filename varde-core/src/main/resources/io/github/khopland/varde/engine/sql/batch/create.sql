WITH b AS (
    INSERT INTO varde.batch (
        id, created_at, total, pending, on_completed, on_exhausted, on_discarded, on_cancelled
    ) VALUES (?, (now() + (?::bigint * interval '1 microsecond')), ?, ?, ?, ?, ?, ?)
),
kids AS (
    UPDATE varde.run_queue q
    SET batch_id = ?
    WHERE q.task_id = ANY (?)
    RETURNING 1
),
held AS (
    UPDATE varde.run_queue q
    SET state = 3
    WHERE q.task_id = ANY (?)
      AND q.claims = 0
    RETURNING 1
)
SELECT (SELECT count(*) FROM kids)::int, (SELECT count(*) FROM held)::int
