-- Completes each given batch that is sealed and has nothing pending, and pushes its onComplete task, in one
-- statement. The row lock on the batch makes the transition happen once: a concurrent caller waits, re-checks
-- state = 1 on the new row version, and skips it. A batch whose onComplete topic was deleted completes without one.
WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
),
locked AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id = ANY (?::bigint[])
      AND b.state = 1
      AND b.pending_count = 0
    ORDER BY b.batch_id
    FOR UPDATE
),
done AS (
    UPDATE varde.task_batch b
    SET state        = 2,
        completed_at = ctx.ts_now
    FROM ctx, locked l
    WHERE b.batch_id = l.batch_id
      AND b.state = 1
      AND b.pending_count = 0
    RETURNING b.batch_id, b.name, b.total_count, b.succeeded_count, b.dead_letter_count, b.cancelled_count,
              b.filtered_count, b.expired_count, b.on_complete_topic_id, b.on_complete_identifier,
              b.on_complete_content_type, b.on_complete_payload, b.on_complete_headers
),
callbacks AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, run_at, topic_id, state, priority, lane_shard, fairness_key, replaceable,
        identifier, content_type, payload, headers, system_meta
    )
    SELECT
        nextval('varde.task_id_seq'),
        ctx.ts_now,
        ctx.ts_now,
        d.on_complete_topic_id,
        0::smallint,
        0::smallint,
        CASE WHEN t.ordering IN (1, 2) THEN (hashtext(d.on_complete_identifier) & 63)::smallint END,
        CASE WHEN t.ordering = 2 THEN d.on_complete_identifier END,
        t.replaceable,
        d.on_complete_identifier,
        COALESCE(d.on_complete_content_type, 'bin'),
        d.on_complete_payload,
        d.on_complete_headers,
        jsonb_build_object(
            'batch_summary.id',            d.batch_id::text,
            'batch_summary.name',          d.name,
            'batch_summary.total',         d.total_count::text,
            'batch_summary.succeeded',     d.succeeded_count::text,
            'batch_summary.dead_lettered', d.dead_letter_count::text,
            'batch_summary.cancelled',     d.cancelled_count::text,
            'batch_summary.filtered',      d.filtered_count::text,
            'batch_summary.expired',       d.expired_count::text
        )
    FROM done d
    CROSS JOIN ctx
    JOIN varde.topic t ON t.id = d.on_complete_topic_id
    ORDER BY d.batch_id
    RETURNING topic_id
)
SELECT (SELECT count(*) FROM done)::int AS completed,
       ARRAY(SELECT DISTINCT c.topic_id FROM callbacks c) AS woken
