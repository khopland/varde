SELECT r.task_id
FROM unnest(:identifiers::text[]) AS i(identifier)
CROSS JOIN LATERAL (
    SELECT p.task_id
    FROM varde.run_queue p
    WHERE p.topic_id = :topic::int AND p.identifier = i.identifier AND p.replaceable
    OFFSET 0 -- keeps this a lookup for each identifier
) r
