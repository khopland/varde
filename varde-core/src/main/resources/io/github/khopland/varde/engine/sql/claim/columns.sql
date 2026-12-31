q.task_id, q.claims, q.identifier, q.created_at, q.failures, q.priority, q.content_type, q.payload, q.headers::text,
q.system_meta::text, q.parent_id, q.root_id, q.batch_id,
-- lean: nothing to keep or count when it succeeds
q.batch_id IS NULL AND q.dedup_until IS NULL AND (SELECT ctx.lean FROM ctx) AS lean,
q.cancel_requested_at IS NOT NULL AS cancel_requested
