-- What a node follows of the topics it runs
SELECT t.id,
       t.settings_version,
       t.ordering,
       t.lane_blocking > 0 AS lane_blocking,
       (t.concurrency ->> 'per_node')::int AS per_node,
       (t.concurrency ->> 'global_max')::int AS global_max,
       (t.concurrency ->> 'batch_size')::int AS batch_size,
       (t.concurrency ->> 'updated_at')::timestamptz AS updated_at,
       t.concurrency ->> 'updated_by' AS updated_by,
       CASE WHEN (t.concurrency ->> 'global_max') IS NOT NULL THEN
           (SELECT count(*)::int FROM varde.node n
            WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND (n.id = :node::bigint OR t.id = ANY (n.topics)))
       END AS live_nodes,
       CASE WHEN (t.concurrency ->> 'global_max') IS NOT NULL THEN
           (SELECT count(*)::int FROM varde.node n
            WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND t.id = ANY (n.topics) AND n.id < :node::bigint)
       END AS node_rank
FROM varde.topic t
WHERE t.id = ANY (:topics::int[])
