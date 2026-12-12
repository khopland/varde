WITH target AS (%s),
del AS (
    DELETE FROM varde.dead_letter d
    WHERE d.task_id IN (SELECT task_id FROM target)
    RETURNING d.task_id, d.created_at, d.topic_id, d.identifier, d.claims, d.failures, d.last_error,
              d.batch_id
),
%s,
ins AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
    )
    SELECT del.task_id, del.created_at, ?, del.topic_id, del.identifier, 4,
           del.claims, del.failures, del.last_error
    FROM del
    RETURNING topic_id AS tid
)
SELECT ins.tid, count(*)::int FROM ins GROUP BY ins.tid
