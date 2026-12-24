-- A piece of a deleted topic's finished tasks; returns their outcomes. In the order of task_outcome_topic_idx, which
-- finds the piece without reading the rest.
DELETE FROM varde.task_outcome o
WHERE o.ctid = ANY (ARRAY(
    SELECT x.ctid
    FROM varde.task_outcome x
    WHERE x.topic_id = :topic::int
    ORDER BY x.outcome, x.completed_at DESC, x.task_id DESC
    LIMIT (SELECT :limit::int)
))
RETURNING o.outcome
