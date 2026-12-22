-- Inserts nothing when the topic is gone or the batch takes no tasks
{{before}}
INSERT INTO varde.run_queue AS q (
    task_id, topic_id, created_at, run_at, expires_at, dedup_until, parent_id, root_id, batch_id, priority, stage,
    lane_slot, coalescable, replaceable, identifier, lane_key, dedup_key, content_type, suspend_reason, payload, headers,
    system_meta
)
SELECT v.task_id, t.id, :now, v.run_at, :now + interval '1 microsecond' * v.ttl_us,
       :now + interval '1 microsecond' * v.window_us, v.parent_id, v.root_id, :batch::bigint, COALESCE(v.priority, 0),
       s.stage, CASE WHEN s.stage = 3 AND t.ordering = 1 THEN -v.task_id END, {{coalescable}}, t.replaceable,
       v.identifier, {{> task/lane_key}}, v.dedup_key, v.content_type, v.suspend_reason, v.payload, v.headers, v.system_meta
FROM varde.topic t
CROSS JOIN LATERAL (
    SELECT nextval('varde.task_id_seq') AS task_id, u.identifier, u.content_type, u.payload, u.priority,
           u.ttl_us, u.parent_id, u.root_id, u.dedup_key, u.window_us, u.suspended, u.suspend_reason,
           u.headers::jsonb AS headers, u.system_meta::jsonb AS system_meta,
           COALESCE(LEAST(u.run_at, :now + interval '1 microsecond' * u.delay_us), :now) AS run_at
    FROM (SELECT *
          FROM unnest(:identifiers::text[], :content_types::text[], :payloads::bytea[], :headers::text[],
                      :system_metas::text[], :priorities::smallint[], :run_ats::timestamptz[], :delays::bigint[],
                      :ttls::bigint[], :parent_ids::bigint[], :root_ids::bigint[],
                      :dedup_keys::text[], :windows::bigint[], :suspended::boolean[], :suspend_reasons::text[])
               WITH ORDINALITY AS a(identifier, content_type, payload, headers, system_meta, priority, run_at, delay_us,
                                    ttl_us, parent_id, root_id, dedup_key, window_us, suspended,
                                    suspend_reason, ord)
          ORDER BY a.ord) u
) v
CROSS JOIN LATERAL (SELECT CASE WHEN v.suspended THEN 3 WHEN v.run_at > :now THEN 2 ELSE 0 END AS stage) s
WHERE t.id = :topic::int
  AND (:batch::bigint IS NULL OR EXISTS (SELECT 1 FROM varde.task_batch b
       WHERE b.batch_id = :batch::bigint AND (b.state = 0 OR (b.state = 1 AND :batch_member::boolean))))
{{conflict}}
{{after}}
