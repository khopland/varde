WITH target AS (%s),
src AS MATERIALIZED (
    SELECT s.*, nextval('varde.task_id_seq') AS new_id
    FROM (
        SELECT o.task_id, o.topic_id, o.identifier, b.content_type, b.payload, b.headers,
               b.system_meta, b.root_id
        FROM target tg
        JOIN varde.task_outcome o ON o.completed_at = tg.completed_at AND o.task_id = tg.task_id
        JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
        ORDER BY o.task_id ASC
    ) s
),
body AS (
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    )
    SELECT s.new_id, ?, s.topic_id, s.identifier, s.content_type, s.payload,
           COALESCE(s.headers, '{}'::jsonb),
           COALESCE(s.system_meta, '{}'::jsonb) || jsonb_build_object('replayed_from', s.task_id),
           s.task_id, COALESCE(s.root_id, s.task_id)
    FROM src s
),
rq AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at
    )
    SELECT s.new_id, ?, s.topic_id,
           CASE WHEN COALESCE(t.ordering, 0) = 1 THEN (hashtext(s.identifier) & 63)::smallint END,
           s.identifier, NULL, false, 0, 0, ?
    FROM src s
    LEFT JOIN varde.topic t ON t.id = s.topic_id
)
SELECT s.task_id, s.new_id, s.topic_id FROM src s ORDER BY s.task_id ASC
