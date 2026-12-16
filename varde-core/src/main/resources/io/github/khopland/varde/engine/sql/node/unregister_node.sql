WITH clk AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
),
stop_node AS (
    UPDATE varde.node
    SET stopped_at = COALESCE(stopped_at, clk.ts),
        expires_at = LEAST(expires_at, clk.ts)
    FROM clk
    WHERE id = ?
),
release_shards AS (
    UPDATE varde.singular_shard
    SET node_id     = NULL,
        lease_until = '-infinity'
    WHERE node_id = ?
),
cancelled AS (
    DELETE FROM varde.run_queue q
    WHERE q.node_id = ?
      AND q.state   = 1
      AND q.cancel_requested_at IS NOT NULL
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
ins_cancelled AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT d.task_id, d.created_at, (SELECT ts FROM clk),
           d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id
    FROM cancelled d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
)
UPDATE varde.run_queue
SET state   = 0,
    node_id = NULL
WHERE node_id = ?
  AND state   = 1
  AND cancel_requested_at IS NULL
