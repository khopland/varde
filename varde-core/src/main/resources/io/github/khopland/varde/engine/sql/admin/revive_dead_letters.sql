WITH target AS (%s),
del AS (
    DELETE FROM varde.dead_letter d
    WHERE d.task_id IN (SELECT task_id FROM target)
    RETURNING d.task_id, d.topic_id, d.identifier, d.content_type, d.payload, d.headers, d.system_meta,
              d.parent_id, d.root_id, d.batch_id
),
%s,
src AS MATERIALIZED (
    SELECT s.*, nextval('varde.task_id_seq') AS new_id
    FROM (SELECT * FROM del ORDER BY task_id ASC) s
),
body AS (
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    )
    SELECT s.new_id, ?, s.topic_id, s.identifier, s.content_type, s.payload,
           COALESCE(s.headers, '{}'::jsonb),
           COALESCE(s.system_meta, '{}'::jsonb) || jsonb_build_object('revived_from', s.task_id),
           s.parent_id, s.root_id
    FROM src s
),
rq AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at, batch_id
    )
    SELECT s.new_id, ?, s.topic_id,
           CASE WHEN COALESCE(t.ordering, 0) = 1 THEN (hashtext(s.identifier) & 63)::smallint END,
           s.identifier, NULL, false, 0, 1, ?, s.batch_id
    FROM src s
    LEFT JOIN varde.topic t ON t.id = s.topic_id
)
SELECT s.topic_id, count(*)::int FROM src s GROUP BY s.topic_id
