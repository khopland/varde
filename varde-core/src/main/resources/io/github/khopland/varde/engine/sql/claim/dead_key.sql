-- Whether a dead letter blocks the key of h. Asks for the first key from this one on, because an equality could use an
-- index over all the topic's dead letters.
(SELECT ctx.lane_blocking FROM ctx) > 0 AND h.lane_key = (
    SELECT d.identifier FROM varde.task_outcome d
    WHERE d.topic_id = :topic::int AND d.outcome = 6 AND d.identifier >= h.lane_key
    ORDER BY d.identifier LIMIT 1)
