-- Completes sealed batches with nothing pending, the given ones or any when :batches is null, and queues their
-- onComplete tasks
WITH done AS (
    UPDATE varde.task_batch b
    SET state = 2, completed_at = :now
    WHERE b.batch_id = ANY (ARRAY(
        SELECT r.batch_id
        FROM varde.task_batch r
        WHERE r.state = 1 AND r.pending_count = 0 AND (:batches::bigint[] IS NULL OR r.batch_id = ANY (:batches::bigint[]))
        ORDER BY r.batch_id
        LIMIT :limit::int
        FOR UPDATE
    ))
    RETURNING b.*
),
queued AS (
    INSERT INTO varde.run_queue (
        task_id, topic_id, created_at, run_at, replaceable, identifier, lane_key, content_type, payload, headers, system_meta
    )
    SELECT nextval('varde.task_id_seq'), t.id, :now, :now, t.replaceable, v.identifier, {{> task/lane_key}},
           v.on_complete_content_type, v.on_complete_payload, v.on_complete_headers, v.system_meta
    FROM (SELECT d.*, d.on_complete_identifier AS identifier, jsonb_build_object(
                     'batch_summary.id', d.batch_id::text, 'batch_summary.name', d.name,
                     'batch_summary.total', d.total_count::text, 'batch_summary.succeeded', d.succeeded_count::text,
                     'batch_summary.dead_lettered', d.dead_letter_count::text,
                     'batch_summary.cancelled', d.cancelled_count::text,
                     'batch_summary.filtered', d.filtered_count::text,
                     'batch_summary.expired', d.expired_count::text) AS system_meta
          FROM done d) v
    JOIN varde.topic t ON t.id = v.on_complete_topic_id
)
SELECT COALESCE(d.on_complete_topic_id, 0) AS topic_id, count(*)::int AS tasks, NULL::bigint[] AS ready_batches
FROM done d
GROUP BY 1
