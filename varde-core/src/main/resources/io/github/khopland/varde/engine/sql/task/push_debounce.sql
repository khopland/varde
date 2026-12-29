-- Inserts nothing when the topic is gone. Slides run_at forward on conflict, capped at created_at + max_wait.
WITH src AS MATERIALIZED (
    SELECT u.identifier COLLATE "C" AS identifier, u.content_type, u.payload, u.priority, u.ttl_us, u.parent_id, u.root_id,
           u.headers::jsonb AS headers, u.system_meta::jsonb AS system_meta,
           :now + interval '1 microsecond' * u.delay_us AS run_at, u.max_wait_us
    FROM unnest(:identifiers::text[], :content_types::text[], :payloads::bytea[], :headers::text[],
                :system_metas::text[], :priorities::smallint[], :delays::bigint[], :max_waits::bigint[],
                :ttls::bigint[], :parent_ids::bigint[], :root_ids::bigint[])
         AS u(identifier, content_type, payload, headers, system_meta, priority, delay_us, max_wait_us,
              ttl_us, parent_id, root_id)
)
INSERT INTO varde.run_queue AS q (
    task_id, topic_id, created_at, run_at, expires_at, dedup_until, parent_id, root_id, batch_id, priority, stage,
    lane_slot, coalescable, replaceable, identifier, lane_key, dedup_key, content_type, suspend_reason, payload, headers,
    system_meta
)
SELECT nextval('varde.task_id_seq'), t.id, :now, v.run_at, :now + interval '1 microsecond' * v.ttl_us,
       NULL, v.parent_id, v.root_id, NULL, COALESCE(v.priority, 0),
       2, NULL, true, t.replaceable,
       v.identifier, {{> task/lane_key}}, NULL, v.content_type, NULL, v.payload, v.headers, v.system_meta
FROM varde.topic t
CROSS JOIN src v
WHERE t.id = :topic::int
ORDER BY v.identifier
ON CONFLICT (topic_id, identifier) WHERE coalescable AND stage <> 3 DO UPDATE
SET priority = GREATEST(q.priority, EXCLUDED.priority),
    (run_at, stage) = (
        SELECT LEAST(q.created_at + interval '1 microsecond' * s.max_wait_us, GREATEST(q.run_at, EXCLUDED.run_at)),
               CASE WHEN LEAST(q.created_at + interval '1 microsecond' * s.max_wait_us, GREATEST(q.run_at, EXCLUDED.run_at)) > :now
                    THEN 2 ELSE 0 END
        FROM src s
        WHERE s.identifier = EXCLUDED.identifier
    ),
    expires_at = EXCLUDED.expires_at,
    content_type = EXCLUDED.content_type,
    payload = EXCLUDED.payload,
    headers = EXCLUDED.headers,
    lane_key = EXCLUDED.lane_key,
    system_meta = CASE WHEN q.system_meta ->> 'signals' IS NULL THEN EXCLUDED.system_meta
        ELSE COALESCE(EXCLUDED.system_meta, '{}') || jsonb_build_object('signals', q.system_meta ->> 'signals') END,
    parent_id = COALESCE(EXCLUDED.parent_id, q.parent_id),
    root_id = COALESCE(EXCLUDED.root_id, q.root_id)
RETURNING q.task_id, q.identifier, q.xmax = 0 AS inserted, q.stage = 0 AS ready, q.run_at
