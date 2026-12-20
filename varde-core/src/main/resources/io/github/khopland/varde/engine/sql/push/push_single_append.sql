WITH ctx AS (
    -- No row when the topic is gone: the statement then inserts nothing and the caller resolves the name again
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           (t.ordering = 1) AS is_singular,
           (t.ordering = 2) AS is_fair,
           t.replaceable
    FROM varde.topic t
    WHERE t.id = ?
)
INSERT INTO varde.run_queue (
    task_id, created_at, run_at, topic_id, state, priority, lane_shard, fairness_key, replaceable,
    expires_at, parent_id, root_id, identifier, content_type, payload, headers, system_meta, suspend_reason
)
SELECT
    nextval('varde.task_id_seq'),
    ctx.ts_now,
    v.run_at,
    ?,
    CASE WHEN v.suspended THEN 3::smallint WHEN v.run_at <= ctx.ts_now THEN 0::smallint ELSE 2::smallint END,
    COALESCE(v.prio, 0::smallint),
    CASE WHEN ctx.is_singular THEN (hashtext(v.ident) & 63)::smallint
         WHEN ctx.is_fair THEN (hashtext(COALESCE(v.smeta ->> 'fairness_key', v.ident)) & 63)::smallint
         ELSE NULL::smallint END,
    CASE WHEN ctx.is_fair THEN COALESCE(v.smeta ->> 'fairness_key', v.ident) END,
    ctx.replaceable,
    v.expires_at,
    v.parent_id,
    v.root_id,
    v.ident,
    COALESCE(v.ctype, 'bin'),
    v.payload,
    v.hdrs,
    v.smeta,
    CASE WHEN v.suspended THEN v.suspend_reason ELSE NULL END
FROM ctx,
     LATERAL (
         SELECT
             p.ident, p.ctype, p.payload, p.hdrs, p.smeta, p.prio, p.parent_id, p.root_id,
             COALESCE(p.suspended, false) AS suspended,
             p.suspend_reason,
             COALESCE(
                 p.rat,
                 CASE WHEN p.delay_us IS NOT NULL AND p.delay_us > 0
                      THEN ctx.ts_now + (p.delay_us * interval '1 microsecond')
                      ELSE ctx.ts_now END
             ) AS run_at,
             COALESCE(
                 p.eat,
                 CASE WHEN p.ttl_us IS NOT NULL
                      THEN ctx.ts_now + (p.ttl_us * interval '1 microsecond')
                      ELSE NULL::timestamptz END
             ) AS expires_at
         FROM (
             SELECT
                 ?::text        AS ident,
                 ?::text        AS ctype,
                 ?::bytea       AS payload,
                 ?::jsonb       AS hdrs,
                 ?::jsonb       AS smeta,
                 ?::bigint      AS parent_id,
                 ?::bigint      AS root_id,
                 ?::smallint    AS prio,
                 ?::timestamptz AS rat,
                 ?::bigint      AS delay_us,
                 ?::timestamptz AS eat,
                 ?::bigint      AS ttl_us,
                 ?::boolean     AS suspended,
                 ?::text        AS suspend_reason
         ) p
     ) v
RETURNING task_id
