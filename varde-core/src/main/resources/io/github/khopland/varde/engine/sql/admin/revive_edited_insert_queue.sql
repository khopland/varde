INSERT INTO varde.run_queue (
    task_id, created_at, topic_id, lane_shard, identifier,
    dedup_key, coalescable, state, priority, run_at, batch_id,
    content_type, payload, headers, system_meta, parent_id, root_id
)
SELECT nextval('varde.task_id_seq'), ?, ?,
       CASE WHEN COALESCE((SELECT ordering FROM varde.topic WHERE id = ?), 0) = 1
            THEN (hashtext(?) & 63)::smallint
            ELSE NULL::smallint END,
       ?, NULL, false, 0, 1, ?, ?,
       ?, ?, COALESCE(?::jsonb, '{}'::jsonb),
       COALESCE(?::jsonb, '{}'::jsonb) || jsonb_build_object('revived_from', ?::bigint),
       ?, ?
RETURNING task_id
