WITH del AS (
    DELETE FROM varde.run_queue q
    WHERE q.topic_id = ? AND q.identifier = ? AND q.claims = 0 AND q.state IN (0, 2)
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
),
ins AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures
    FROM del d
    RETURNING 1
),
%s
SELECT count(*)::int FROM ins
