-- For a node that runs no tasks: what time it is, and whether any other node does run tasks
SELECT clock_timestamp() AS server_time,
       EXISTS (SELECT 1 FROM varde.node n WHERE n.stopped_at IS NULL AND n.expires_at > :clock) AS workers_live
