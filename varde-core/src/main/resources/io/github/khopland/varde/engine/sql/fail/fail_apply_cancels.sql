WITH cancel_in AS (
    SELECT u.id, u.err
    FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
),
del_cancel AS (
    DELETE FROM varde.run_queue q
    USING cancel_in c
    WHERE q.task_id = c.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err, q.batch_id
),
%s
INSERT INTO varde.task_outcome (
    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
)
SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err
FROM del_cancel d
