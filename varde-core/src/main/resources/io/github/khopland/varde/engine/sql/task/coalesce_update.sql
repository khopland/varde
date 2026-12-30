-- Updates a locked waiting coalescable task with a merged payload, preserving PUSH_COALESCE / PUSH_DEBOUNCE semantics and signals.
WITH incoming AS (
    SELECT t.ordering,
           COALESCE(:priority::smallint, 0) AS priority,
           COALESCE(LEAST(:run_at::timestamptz, :now + interval '1 microsecond' * :delay_us::bigint), :now) AS run_at,
           :max_wait_us::bigint AS max_wait_us,
           :now + interval '1 microsecond' * :ttl_us::bigint AS expires_at,
           :content_type::text AS content_type,
           :payload::bytea AS payload,
           :headers::jsonb AS headers,
           :system_meta::jsonb AS system_meta,
           :parent_id::bigint AS parent_id,
           :root_id::bigint AS root_id
    FROM varde.topic t
    WHERE t.id = :topic::int
)
UPDATE varde.run_queue q
SET priority = GREATEST(q.priority, v.priority),
    run_at = CASE WHEN v.max_wait_us IS NOT NULL
        THEN LEAST(q.created_at + interval '1 microsecond' * v.max_wait_us, GREATEST(q.run_at, v.run_at))
        ELSE LEAST(q.run_at, v.run_at) END,
    stage = CASE WHEN v.max_wait_us IS NOT NULL
        THEN CASE WHEN LEAST(q.created_at + interval '1 microsecond' * v.max_wait_us, GREATEST(q.run_at, v.run_at)) > :now
                  THEN 2 ELSE 0 END
        ELSE CASE WHEN q.stage = 0 OR v.run_at <= :now OR q.run_at <= :now THEN 0 ELSE 2 END END,
    expires_at = v.expires_at,
    content_type = v.content_type,
    payload = v.payload,
    headers = v.headers,
    lane_key = CASE v.ordering WHEN 1 THEN q.identifier
        WHEN 2 THEN COALESCE(v.system_meta ->> 'fairness_key', q.identifier) END,
    system_meta = CASE WHEN q.system_meta ->> 'signals' IS NULL THEN v.system_meta
        ELSE COALESCE(v.system_meta, '{}') || jsonb_build_object('signals', q.system_meta ->> 'signals') END,
    parent_id = COALESCE(v.parent_id, q.parent_id),
    root_id = COALESCE(v.root_id, q.root_id)
FROM incoming v
WHERE q.task_id = :task_id::bigint
  AND q.topic_id = :topic::int
  AND q.coalescable
  AND q.stage <> 3
RETURNING q.task_id, q.stage = 0 AS ready, q.run_at
