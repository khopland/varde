-- Queues a copy of each dead letter (revive) or finished task (replay) in source, a CTE with rows of task_outcome.
-- A revived task rejoins its batch while the batch still runs.
-- When :step_us is set, copies are staggered into the future (stage = 2) at :burst tasks per :step_us from :start_at.
WITH {{source}},
rejoined AS (
    UPDATE varde.task_batch b
    SET dead_letter_count = b.dead_letter_count - c.tasks, pending_count = b.pending_count + c.tasks
    FROM (SELECT s.batch_id, count(*)::int AS tasks FROM source s WHERE s.rejoins GROUP BY s.batch_id ORDER BY s.batch_id) c
    WHERE b.batch_id = c.batch_id AND b.state IN (0, 1)
    RETURNING b.batch_id
),
copy AS MATERIALIZED (
    SELECT nextval('varde.task_id_seq') AS copy_id,
           row_number() OVER (ORDER BY s.task_id) - 1 AS idx,
           s.*
    FROM (SELECT * FROM source ORDER BY task_id) s
),
paced AS (
    SELECT v.*,
           CASE WHEN :step_us::bigint IS NULL THEN :now
                ELSE GREATEST(:now, COALESCE(:start_at::timestamptz, :now)
                     + interval '1 microsecond' * ((v.idx / GREATEST(COALESCE(:burst::int, 1), 1)) * :step_us::bigint))
           END AS target_run_at
    FROM copy v
),
queued AS (
    INSERT INTO varde.run_queue (
        task_id, topic_id, stage, lane_slot, created_at, run_at, parent_id, root_id, batch_id, priority, replaceable,
        identifier, lane_key, content_type, payload, headers, system_meta
    )
    SELECT v.copy_id, v.topic_id,
           CASE WHEN v.target_run_at > :now THEN 2 ELSE 0 END,
           CASE WHEN t.ordering = 1 AND v.target_run_at > :now THEN -v.copy_id END,
           :now, v.target_run_at, v.copy_parent_id, v.copy_root_id, r.batch_id, v.copy_priority,
           t.replaceable, v.identifier, {{> task/lane_key}}, v.content_type, v.payload, v.headers,
           COALESCE(v.system_meta, '{}') - ARRAY['revived_from', 'first_run', 'cursor', 'once', 'signals', 'woken_by'] || v.copy_meta
    FROM paced v
    JOIN varde.topic t ON t.id = v.topic_id
    LEFT JOIN rejoined r ON r.batch_id = v.batch_id AND v.rejoins
)
SELECT c.task_id, c.copy_id, c.topic_id, c.target_run_at AS run_at FROM paced c ORDER BY c.task_id
