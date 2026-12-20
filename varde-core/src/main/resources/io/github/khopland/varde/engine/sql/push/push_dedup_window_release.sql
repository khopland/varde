-- Releases dedup_window rows claimed in this transaction whose task was not inserted into run_queue
-- (rare race with a concurrent plain dedupKey(key) push that committed into run_queue first).
DELETE FROM varde.dedup_window w
USING unnest(?::text[], ?::bigint[]) AS u(dedup_key, task_id)
WHERE w.topic_id = ?
  AND w.dedup_key = u.dedup_key
  AND w.task_id = u.task_id
