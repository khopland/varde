SELECT k.dedup_key, COALESCE(q.task_id, w.task_id)
FROM unnest(?::text[]) AS k(dedup_key)
LEFT JOIN varde.run_queue q
       ON q.topic_id = ? AND q.dedup_key = k.dedup_key AND q.dedup_key IS NOT NULL
LEFT JOIN varde.dedup_window w
       ON w.topic_id = ? AND w.dedup_key = k.dedup_key
WHERE COALESCE(q.task_id, w.task_id) IS NOT NULL
