WITH due AS (
    SELECT d.task_id
    FROM varde.dead_letter d
    WHERE d.topic_id = ?
      AND d.dead_at <= ?
      AND (?::int IS NULL OR COALESCE((d.system_meta->>'auto_revives')::int, 0) < ?::int)
    ORDER BY d.dead_at ASC, d.task_id ASC
    LIMIT ?
    FOR UPDATE SKIP LOCKED
),
del AS (
    DELETE FROM varde.dead_letter d
    USING due
    WHERE d.task_id = due.task_id
    RETURNING d.task_id, d.topic_id, d.identifier, d.content_type, d.payload, d.headers, d.system_meta,
              d.parent_id, d.root_id
),
src AS MATERIALIZED (
    SELECT s.*, nextval('varde.task_id_seq') AS new_id
    FROM (SELECT * FROM del ORDER BY task_id ASC) s
),
rq AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT s.new_id, ?, s.topic_id,
           CASE WHEN COALESCE(t.ordering, 0) = 1 THEN (hashtext(s.identifier) & 63)::smallint END,
           s.identifier, NULL, false, COALESCE(t.replaceable, false), 0, 1, ?,
           s.content_type, s.payload,
           s.headers,
           COALESCE(s.system_meta, '{}'::jsonb) || jsonb_build_object(
               'revived_from', s.task_id,
               'auto_revives', COALESCE((s.system_meta->>'auto_revives')::int, 0) + 1
           ),
           s.parent_id, s.root_id
    FROM src s
    LEFT JOIN varde.topic t ON t.id = s.topic_id
)
SELECT count(*)::int FROM src
