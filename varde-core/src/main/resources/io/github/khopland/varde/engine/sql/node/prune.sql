DELETE FROM varde.node n
WHERE COALESCE(n.stopped_at, n.expires_at) < :clock - interval '1 millisecond' * :retention_ms::bigint
  AND NOT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id)
