-- No row, and so nothing to claim, when the topic is paused or has another ordering, or the node lost its lease
ctx AS MATERIALIZED (
    SELECT t.lane_blocking, t.max_concurrency_per_key AS cap, t.retention[1] = 0 AS lean
    FROM varde.topic t
    WHERE t.id = :topic::int
      AND t.ordering = {{ordering}}
      AND t.paused_at IS NULL
      AND EXISTS (SELECT 1 FROM varde.node n
                  WHERE n.id = :node::bigint AND n.stopped_at IS NULL AND n.expires_at > :clock)
)
