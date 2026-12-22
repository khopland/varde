-- A replacing push also supersedes the dead letters of its identifier
UPDATE varde.task_outcome o
SET outcome      = CASE WHEN t.retention[2] > 0 THEN 2 ELSE 0 END,
    completed_at = CASE WHEN t.retention[2] > 0 THEN :now ELSE COALESCE(o.dedup_until, :now) END
FROM varde.topic t
WHERE t.id = :topic::int AND t.replaceable
  AND o.topic_id = t.id AND o.identifier = ANY (:identifiers::text[]) AND o.outcome = 6
