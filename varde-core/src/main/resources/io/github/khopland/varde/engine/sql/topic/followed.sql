-- What a node follows of the topics it runs
SELECT t.id, t.ordering, t.lane_blocking > 0 AS lane_blocking, (t.concurrency ->> 'per_node')::int AS per_node
FROM varde.topic t
WHERE t.id = ANY (:topics::int[])
