SELECT dedup_key, task_id
FROM varde.run_queue
WHERE topic_id = ?
  AND dedup_key = ANY(?::text[])
  AND dedup_key IS NOT NULL
