-- Gives a signal to the unfinished tasks of an identifier. One that waits for it becomes ready, and any other keeps it until it
-- waits (settle.sql). woken_by says which one made it ready (Signals.WOKEN_BY). An empty value says that a task has waited in
-- vain (housekeeping/promote.sql): then it is too late.
WITH told AS (
    UPDATE varde.run_queue q
    SET system_meta    = COALESCE(q.system_meta, '{}') || jsonb_build_object('signals',
            (COALESCE(q.system_meta ->> 'signals', '{}')::jsonb || jsonb_build_object(:name::text, :value::text))::text)
            || CASE WHEN q.stage = 2 AND q.suspend_reason = :name::text
                THEN jsonb_build_object('woken_by', split_part(:value::text, ' ', 1)) ELSE '{}' END,
        stage          = CASE WHEN q.stage = 2 AND q.suspend_reason = :name::text THEN 0 ELSE q.stage END,
        lane_slot      = CASE WHEN q.stage = 2 AND q.suspend_reason = :name::text THEN NULL ELSE q.lane_slot END,
        run_at         = CASE WHEN q.stage = 2 AND q.suspend_reason = :name::text THEN :now ELSE q.run_at END,
        suspend_reason = CASE WHEN q.stage = 2 AND q.suspend_reason = :name::text THEN NULL ELSE q.suspend_reason END
    WHERE q.task_id = ANY (ARRAY(
            SELECT p.task_id FROM varde.run_queue p
            WHERE p.topic_id = :topic::int AND p.identifier = :identifier::text AND p.replaceable
            ORDER BY p.task_id + 0
            FOR UPDATE))
      AND (q.system_meta ->> 'signals')::jsonb ->> :name::text IS DISTINCT FROM ''
    RETURNING q.topic_id
)
SELECT t.topic_id, count(*)::int AS tasks, NULL::bigint[] AS ready_batches FROM told t GROUP BY t.topic_id
