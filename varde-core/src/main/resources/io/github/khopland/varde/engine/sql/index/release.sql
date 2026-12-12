UPDATE varde.maintenance_lock
   SET finished_at = now()
 WHERE name = ? AND node_id = ? AND finished_at IS NULL
