-- Counts new members before they exist, in the same transaction, so the batch cannot complete without them. A member's
-- own follow-ups may still join a sealed batch: the member is pending, so the batch has not completed. The lock keeps
-- the topic until the members are in the queue: were it deleted in between, nothing would ever count them down again.
UPDATE varde.task_batch b
SET total_count = b.total_count + :tasks::int, pending_count = b.pending_count + :tasks::int
WHERE b.batch_id = :batch::bigint
  AND (b.state = 0 OR (b.state = 1 AND :batch_member::boolean))
  AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = :topic::int FOR KEY SHARE)
