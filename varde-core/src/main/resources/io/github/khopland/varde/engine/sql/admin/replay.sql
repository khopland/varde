WITH target AS (%s),
src AS MATERIALIZED (
    SELECT s.*, nextval('varde.task_id_seq') AS new_id
    FROM (
        SELECT tg.task_id, tg.topic_id, tg.identifier, tg.content_type, tg.payload,
               tg.headers, tg.system_meta, tg.root_id
        FROM target tg
        ORDER BY tg.task_id ASC
    ) s
),
rq AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT s.new_id, ?, s.topic_id,
           CASE COALESCE(t.ordering, 0)
               WHEN 1 THEN (hashtext(s.identifier) & 63)::smallint
               WHEN 2 THEN (hashtext(COALESCE(s.system_meta ->> 'fairness_key', s.identifier)) & 63)::smallint
           END,
           CASE WHEN t.ordering = 2 THEN COALESCE(s.system_meta ->> 'fairness_key', s.identifier) END,
           s.identifier, NULL, false, COALESCE(t.replaceable, false), 0, 0, ?,
           s.content_type, s.payload,
           s.headers,
           (COALESCE(s.system_meta, '{}'::jsonb) - 'batch_id') || jsonb_build_object('replayed_from', s.task_id),
           s.task_id, COALESCE(s.root_id, s.task_id)
    FROM src s
    LEFT JOIN varde.topic t ON t.id = s.topic_id
)
SELECT s.task_id, s.new_id, s.topic_id FROM src s ORDER BY s.task_id ASC
