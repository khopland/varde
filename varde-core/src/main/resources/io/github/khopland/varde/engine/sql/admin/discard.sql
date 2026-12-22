-- Turns dead letters into discarded tasks, which the topic keeps for a while
WITH discarded AS (
    UPDATE varde.task_outcome o
    SET outcome      = CASE WHEN t.retention[4] > 0 THEN 4 ELSE 0 END,
        completed_at = CASE WHEN t.retention[4] > 0 THEN :now ELSE COALESCE(o.dedup_until, :now) END,
        system_meta  = COALESCE(o.system_meta, '{}') || :audit::jsonb
    FROM varde.topic t
    WHERE t.id = o.topic_id AND o.task_id = ANY (ARRAY({{target}} FOR UPDATE OF q {{wait}}))
    RETURNING o.topic_id
)
SELECT d.topic_id, count(*)::int AS tasks, NULL::bigint[] AS ready_batches FROM discarded d GROUP BY d.topic_id
