-- Queues a copy of each dead letter (revive) or finished task (replay) in source, a CTE with rows of task_outcome.
-- A revived task rejoins its batch while the batch still runs.
WITH {{source}},
rejoined AS (
    UPDATE varde.task_batch b
    SET dead_letter_count = b.dead_letter_count - c.tasks, pending_count = b.pending_count + c.tasks
    FROM (SELECT s.batch_id, count(*)::int AS tasks FROM source s WHERE s.rejoins GROUP BY s.batch_id) c
    WHERE b.batch_id = c.batch_id AND b.state IN (0, 1)
    RETURNING b.batch_id
),
copy AS MATERIALIZED (
    SELECT nextval('varde.task_id_seq') AS copy_id, s.*
    FROM (SELECT * FROM source ORDER BY task_id) s
),
queued AS (
    INSERT INTO varde.run_queue (
        task_id, topic_id, created_at, run_at, parent_id, root_id, batch_id, priority, replaceable, identifier, lane_key,
        content_type, payload, headers, system_meta
    )
    SELECT v.copy_id, v.topic_id, :now, :now, v.copy_parent_id, v.copy_root_id, r.batch_id, v.copy_priority,
           t.replaceable, v.identifier, {{> task/lane_key}}, v.content_type, v.payload, v.headers,
           COALESCE(v.system_meta, '{}') - ARRAY['revived_from', 'auto_revives', 'first_run', 'cursor', 'once'] || v.copy_meta
    FROM copy v
    JOIN varde.topic t ON t.id = v.topic_id
    LEFT JOIN rejoined r ON r.batch_id = v.batch_id AND v.rejoins
)
SELECT c.task_id, c.copy_id, c.topic_id FROM copy c ORDER BY c.task_id
