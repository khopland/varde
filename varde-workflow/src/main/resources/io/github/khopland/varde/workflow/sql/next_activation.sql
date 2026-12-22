-- When the next message to a run or to one of its descendants is due, also if a worker already has it
WITH RECURSIVE tree AS (
    SELECT id, workflow_name FROM varde.workflow_run WHERE id = :id::uuid
    UNION ALL
    SELECT c.id, c.workflow_name FROM varde.workflow_run c JOIN tree p ON c.parent_run_id = p.id
)
SELECT min(q.run_at)
  FROM tree
  JOIN varde.topic t ON t.name = 'workflow.' || tree.workflow_name
  JOIN varde.run_queue q ON q.topic_id = t.id AND q.identifier = tree.id::text
 WHERE q.stage IN (0, 1, 2)
