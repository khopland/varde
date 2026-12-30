-- Tells of each topic as many of the nodes that run it as :nodes says, picked at random. If none is known to live, it tells all.
SELECT pg_notify(:channel::text, x.names || ':' || string_agg(x.topic::text, ','))
FROM (
    SELECT w.topic, :sender::bigint || COALESCE('>' || r.id, '') AS names
    FROM unnest(:topics::int[], :nodes::int[]) w(topic, nodes)
    LEFT JOIN LATERAL (
        SELECT n.id
        FROM varde.node n
        WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND (n.topics IS NULL OR w.topic = ANY (n.topics))
        ORDER BY random()
        LIMIT w.nodes
    ) r ON true
) x
GROUP BY x.names
