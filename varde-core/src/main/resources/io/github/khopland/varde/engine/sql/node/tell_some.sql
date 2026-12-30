-- Tells of each topic as many of the nodes that run it as :nodes says, picked at random, and not the sender where :others is true.
-- If none is known to live, it tells all, except that there is nobody to tell if the sender is the only one
SELECT pg_notify(:channel::text, x.names || ':' || string_agg(x.topic::text, ','))
FROM (
    SELECT w.topic, :sender::bigint || COALESCE('>' || r.id, '') AS names
    FROM unnest(:topics::int[], :others::boolean[], :nodes::int[]) w(topic, others, nodes)
    LEFT JOIN LATERAL (
        SELECT n.id
        FROM varde.node n
        WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND (n.topics IS NULL OR w.topic = ANY (n.topics))
          AND NOT (w.others AND n.id = :sender::bigint)
        ORDER BY random()
        LIMIT w.nodes
    ) r ON true
    WHERE r.id IS NOT NULL OR NOT w.others
) x
GROUP BY x.names
