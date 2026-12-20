-- A revived dead letter rejoins its batch while the batch still runs (open or sealed): it is pending again.
-- Otherwise the new task runs on its own.
WITH p AS (
    SELECT ?::bigint      AS batch_id,
           ?::timestamptz AS created_at,
           ?::int         AS topic_id,
           ?::text        AS identifier,
           ?::timestamptz AS run_at,
           ?::text        AS content_type,
           ?::bytea       AS payload,
           ?::jsonb       AS headers,
           ?::jsonb       AS system_meta,
           ?::bigint      AS revived_from,
           ?::bigint      AS parent_id,
           ?::bigint      AS root_id
),
rejoined AS (
    UPDATE varde.task_batch b
    SET dead_letter_count = b.dead_letter_count - 1,
        pending_count     = b.pending_count + 1
    WHERE b.batch_id = (SELECT p.batch_id FROM p)
      AND b.state IN (0, 1)
    RETURNING b.batch_id
)
INSERT INTO varde.run_queue (
    task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
    dedup_key, coalescable, replaceable, state, priority, run_at,
    content_type, payload, headers, system_meta, parent_id, root_id, batch_id
)
SELECT nextval('varde.task_id_seq'), p.created_at, p.topic_id,
       CASE COALESCE(t.ordering, 0)
           WHEN 1 THEN (hashtext(p.identifier) & 63)::smallint
           WHEN 2 THEN (hashtext(COALESCE(p.system_meta ->> 'fairness_key', p.identifier)) & 63)::smallint
       END,
       CASE WHEN t.ordering = 2 THEN COALESCE(p.system_meta ->> 'fairness_key', p.identifier) END,
       p.identifier, NULL, false, COALESCE(t.replaceable, false), 0, 1, p.run_at,
       COALESCE(p.content_type, 'bin'), p.payload, p.headers,
       (COALESCE(p.system_meta, '{}'::jsonb) - 'auto_revives'
            - CASE WHEN EXISTS (SELECT 1 FROM rejoined) THEN '' ELSE 'batch_id' END)
           || jsonb_build_object('revived_from', p.revived_from),
       p.parent_id, p.root_id, (SELECT r.batch_id FROM rejoined r)
FROM p
LEFT JOIN varde.topic t ON t.id = p.topic_id
RETURNING task_id
