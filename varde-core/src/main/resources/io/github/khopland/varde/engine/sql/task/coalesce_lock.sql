-- Locks the waiting, never-claimed coalescable task for (topic, identifier) via run_queue_coalesce_uq.
SELECT q.task_id, q.content_type, q.payload
FROM varde.run_queue q
WHERE q.topic_id = :topic::int
  AND q.identifier = :identifier::text
  AND q.coalescable
  AND q.stage <> 3
FOR UPDATE
