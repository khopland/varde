-- What a node follows of the topics it runs. It counts the nodes that run a topic, and those of them that come before it, only
-- if they share out a limit.
SELECT t.id, t.ordering, t.lane_blocking > 0 AS lane_blocking,
       (t.concurrency ->> 'per_node')::int AS per_node, (t.concurrency ->> 'cluster')::int AS cluster,
       COALESCE(s.nodes, 1) AS nodes, COALESCE(s.nodes_before, 0) AS nodes_before
FROM varde.topic t
LEFT JOIN LATERAL (
    SELECT count(*)::int AS nodes, (count(*) FILTER (WHERE (n.started_at, n.id) < (m.started_at, m.id)))::int AS nodes_before
    FROM varde.node n
    LEFT JOIN varde.node m ON m.id = :node::bigint
    WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND t.id = ANY (n.topics)
) s ON t.concurrency ->> 'cluster' IS NOT NULL OR t.id = ANY (:limited::int[])
WHERE t.id = ANY (:topics::int[])
