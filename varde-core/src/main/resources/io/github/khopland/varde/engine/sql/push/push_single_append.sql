WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           COALESCE((SELECT ordering = 1 FROM varde.topic WHERE id = ?), false) AS is_singular
),
p AS (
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
        ?::bigint      AS ttl_us
),
item AS MATERIALIZED (
    SELECT
        nextval('varde.task_id_seq')                                                         AS id,
        ctx.ts_now                                                                           AS created_at,
        p.ident                                                                              AS identifier,
        CASE WHEN ctx.is_singular THEN (hashtext(p.ident) & 63)::smallint ELSE NULL::smallint END AS lane_shard,
        COALESCE(p.ctype, 'bin')                                                             AS content_type,
        p.payload                                                                            AS payload,
        COALESCE(p.hdrs, '{}'::jsonb)                                                        AS headers,
        COALESCE(p.smeta, '{}'::jsonb)                                                       AS system_meta,
        p.parent_id                                                                          AS parent_id,
        p.root_id                                                                            AS root_id,
        COALESCE(p.prio, 0::smallint)                                                        AS priority,
        COALESCE(
            p.rat,
            CASE WHEN p.delay_us IS NOT NULL AND p.delay_us > 0
                 THEN ctx.ts_now + (p.delay_us * interval '1 microsecond')
                 ELSE ctx.ts_now END
        )                                                                                    AS run_at,
        COALESCE(
            p.eat,
            CASE WHEN p.ttl_us IS NOT NULL
                 THEN ctx.ts_now + (p.ttl_us * interval '1 microsecond')
                 ELSE NULL::timestamptz END
        )                                                                                    AS expires_at
    FROM ctx, p
),
ins_body AS (
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    )
    SELECT id, created_at, ?, identifier, content_type, payload, headers, system_meta,
           parent_id, root_id
    FROM item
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
    FROM item
    RETURNING task_id
)
SELECT id FROM item
