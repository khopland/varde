WITH due AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.stage = 2 AND q.run_at <= :now
    ORDER BY q.run_at
    LIMIT :limit::int
    FOR UPDATE SKIP LOCKED
),
ready AS (
    UPDATE varde.run_queue q
    SET stage = 0, lane_slot = NULL, suspend_reason = NULL,
        -- One that waits for a signal has done so in vain, which it is told by an empty value
        system_meta = CASE WHEN q.suspend_reason IS NULL THEN q.system_meta
            ELSE COALESCE(q.system_meta, '{}') || jsonb_build_object('signals',
                (COALESCE(q.system_meta ->> 'signals', '{}')::jsonb || jsonb_build_object(q.suspend_reason, ''))::text) END
    WHERE q.task_id = ANY (ARRAY(SELECT d.task_id FROM due d))
    RETURNING q.topic_id
)
SELECT r.topic_id, count(*)::int AS tasks, NULL::bigint[] AS ready_batches FROM ready r GROUP BY r.topic_id
