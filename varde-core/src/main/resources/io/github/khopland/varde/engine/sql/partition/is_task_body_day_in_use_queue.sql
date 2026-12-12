SELECT EXISTS(
    SELECT 1 FROM varde.run_queue
    WHERE created_at >= ? AND created_at < ?
)
