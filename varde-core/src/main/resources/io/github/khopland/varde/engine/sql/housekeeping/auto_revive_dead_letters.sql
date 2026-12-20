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
              d.parent_id, d.root_id, d.batch_id
),
-- A revived dead letter rejoins its batch while the batch still runs (open or sealed): it is pending again.
-- Otherwise the new task runs on its own.
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT y.batch_id FROM del y WHERE y.batch_id IS NOT NULL)
      AND b.state IN (0, 1)
    ORDER BY b.batch_id
    FOR UPDATE
),
rejoined AS (
    UPDATE varde.task_batch b
    SET dead_letter_count = b.dead_letter_count - x.n,
        pending_count     = b.pending_count + x.n
    FROM batch_lock bl
    JOIN (SELECT y.batch_id, count(*)::int AS n FROM del y WHERE y.batch_id IS NOT NULL GROUP BY y.batch_id) x
      ON x.batch_id = bl.batch_id
    WHERE b.batch_id = bl.batch_id
      AND b.state IN (0, 1)
    RETURNING b.batch_id
),
src AS MATERIALIZED (
    SELECT s.*, nextval('varde.task_id_seq') AS new_id,
           CASE WHEN s.batch_id = ANY (ARRAY(SELECT r.batch_id FROM rejoined r)) THEN s.batch_id END AS new_batch_id
    FROM (SELECT * FROM del ORDER BY task_id ASC) s
),
rq AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT s.new_id, ?, s.topic_id,
           CASE COALESCE(t.ordering, 0)
               WHEN 1 THEN (hashtext(s.identifier) & 63)::smallint
               WHEN 2 THEN (hashtext(COALESCE(s.system_meta ->> 'fairness_key', s.identifier)) & 63)::smallint
           END,
           CASE WHEN t.ordering = 2 THEN COALESCE(s.system_meta ->> 'fairness_key', s.identifier) END,
           s.identifier, NULL, false, COALESCE(t.replaceable, false), 0, 1, ?,
           s.content_type, s.payload,
           s.headers,
           (COALESCE(s.system_meta, '{}'::jsonb) - CASE WHEN s.new_batch_id IS NULL THEN 'batch_id' ELSE '' END) || jsonb_build_object(
               'revived_from', s.task_id,
               'auto_revives', COALESCE((s.system_meta->>'auto_revives')::int, 0) + 1
           ),
           s.parent_id, s.root_id, s.new_batch_id
    FROM src s
    LEFT JOIN varde.topic t ON t.id = s.topic_id
)
SELECT count(*)::int FROM src
