WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           COALESCE((SELECT ordering = 1 FROM varde.topic WHERE id = ?), false) AS is_singular
),
items AS MATERIALIZED (
    SELECT
        u.ord::int                                                                          AS idx,
        nextval('varde.task_id_seq')                                                        AS id,
        ctx.ts_now                                                                          AS created_at,
        u.ident                                                                             AS identifier,
        CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint ELSE NULL::smallint END AS lane_shard,
        COALESCE(u.ctype, 'bin')                                                            AS content_type,
        u.payload                                                                           AS payload,
        COALESCE(u.hdrs, '{}'::jsonb)                                                       AS headers,
        COALESCE(u.smeta, '{}'::jsonb)                                                      AS system_meta,
        u.parent_id                                                                         AS parent_id,
        u.root_id                                                                           AS root_id,
        COALESCE(u.prio, 0::smallint)                                                       AS priority,
        COALESCE(
            u.rat,
            CASE WHEN u.delay_us IS NOT NULL AND u.delay_us > 0
                 THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                 ELSE ctx.ts_now END
        )                                                                                   AS run_at,
        COALESCE(
            u.eat,
            CASE WHEN u.ttl_us IS NOT NULL
                 THEN ctx.ts_now + (u.ttl_us * interval '1 microsecond')
                 ELSE NULL::timestamptz END
        )                                                                                   AS expires_at
    FROM ctx,
         unnest(?::text[], ?::text[], ?::bytea[], ?::jsonb[], ?::jsonb[], ?::int2[], ?::timestamptz[], ?::bigint[],
                ?::timestamptz[], ?::bigint[], ?::bigint[], ?::bigint[])
         WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, ord)
),
ins_body AS (
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    )
    SELECT id, created_at, ?, identifier, content_type, payload, headers, system_meta,
           parent_id, root_id
    FROM items
    RETURNING id
),
ins_queue AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at, expires_at, batch_id
    )
    SELECT
        id, created_at, ?, lane_shard, identifier,
        NULL, false,
        CASE WHEN ?::boolean THEN 3::smallint WHEN run_at <= created_at THEN 0::smallint ELSE 2::smallint END,
        priority, run_at, expires_at, ?::bigint
    FROM items
    RETURNING task_id
)
SELECT items.idx, items.id
FROM items
ORDER BY items.idx
