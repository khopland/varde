WITH uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
del AS (
    DELETE FROM varde.run_queue q
    USING uniq u
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = ?
      AND q.state   = 1
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
),
%s
INSERT INTO varde.task_outcome (
    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
)
SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
       d.topic_id, d.identifier, ?, d.claims, d.failures
FROM del d
