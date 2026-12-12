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
            LEAST(
                u.rat,
                CASE WHEN u.delay_us IS NOT NULL
                     THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                     ELSE NULL::timestamptz END
            ),
            ctx.ts_now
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
upsert_queue AS (
    INSERT INTO varde.run_queue AS q (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at, expires_at
    )
    SELECT
        i.id, i.created_at, ?, i.lane_shard, i.identifier,
        NULL, true,
        CASE WHEN i.run_at <= i.created_at THEN 0::smallint ELSE 2::smallint END,
        i.priority, i.run_at, i.expires_at
    FROM items i
    ORDER BY i.identifier ASC
    ON CONFLICT (topic_id, identifier) WHERE coalescable AND claims = 0 AND state IN (0, 2)
    DO UPDATE SET
        priority   = GREATEST(q.priority, EXCLUDED.priority),
        run_at     = LEAST(q.run_at, EXCLUDED.run_at),
        state      = CASE WHEN LEAST(q.run_at, EXCLUDED.run_at) <= EXCLUDED.created_at THEN 0::smallint ELSE 2::smallint END,
        expires_at = EXCLUDED.expires_at
    RETURNING q.task_id, q.created_at, q.identifier
),
ins_body AS (
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    )
    SELECT i.id, i.created_at, ?, i.identifier, i.content_type, i.payload, i.headers, i.system_meta,
           i.parent_id, i.root_id
    FROM items i
    JOIN upsert_queue uq ON uq.identifier = i.identifier AND uq.task_id = i.id
    RETURNING id
),
upd_body AS (
    UPDATE varde.task_body b
    SET content_type = i.content_type,
        payload      = i.payload,
        headers      = i.headers,
        system_meta  = i.system_meta,
        parent_id    = COALESCE(i.parent_id, b.parent_id),
        root_id      = COALESCE(i.root_id, b.root_id)
    FROM items i
    JOIN upsert_queue uq ON uq.identifier = i.identifier AND uq.task_id <> i.id
    WHERE b.created_at = uq.created_at
      AND b.id = uq.task_id
    RETURNING b.id
)
SELECT i.idx, uq.task_id, (uq.task_id = i.id) AS inserted
FROM items i
JOIN upsert_queue uq ON uq.identifier = i.identifier
ORDER BY i.idx
