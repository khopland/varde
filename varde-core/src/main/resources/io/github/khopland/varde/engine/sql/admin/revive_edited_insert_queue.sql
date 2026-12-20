-- A revived dead letter rejoins its batch while the batch still runs (open or sealed): it is pending again.
-- Otherwise the new task runs on its own.
WITH rejoined AS (
    UPDATE varde.task_batch b
    SET dead_letter_count = b.dead_letter_count - 1,
        pending_count     = b.pending_count + 1
    WHERE b.batch_id = ?::bigint
      AND b.state IN (0, 1)
    RETURNING b.batch_id
)
INSERT INTO varde.run_queue (
    task_id, created_at, topic_id, lane_shard, identifier,
    dedup_key, coalescable, replaceable, state, priority, run_at,
    content_type, payload, headers, system_meta, parent_id, root_id, batch_id
)
SELECT nextval('varde.task_id_seq'), ?, ?,
       CASE WHEN COALESCE((SELECT ordering FROM varde.topic WHERE id = ?), 0) = 1
            THEN (hashtext(?) & 63)::smallint
            ELSE NULL::smallint END,
       ?, NULL, false, COALESCE((SELECT t.replaceable FROM varde.topic t WHERE t.id = ?), false), 0, 1, ?,
       ?, ?, ?::jsonb,
       (COALESCE(?::jsonb, '{}'::jsonb) - 'auto_revives'
            - CASE WHEN EXISTS (SELECT 1 FROM rejoined) THEN '' ELSE 'batch_id' END)
           || jsonb_build_object('revived_from', ?::bigint),
       ?, ?, (SELECT r.batch_id FROM rejoined r)
RETURNING task_id
