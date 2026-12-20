WITH ctx AS (
    -- No row when the topic is gone: the statement then inserts nothing and the caller resolves the name again
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           (t.ordering = 1) AS is_singular,
           (t.ordering = 2) AS is_fair,
           t.replaceable
    FROM varde.topic t
    WHERE t.id = ?
),
items AS MATERIALIZED (
    SELECT
        u.ord::int                                                                          AS idx,
        nextval('varde.task_id_seq')                                                        AS id,
        ctx.ts_now                                                                          AS created_at,
        u.ident                                                                             AS identifier,
        CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint
             WHEN ctx.is_fair THEN (hashtext(COALESCE(u.smeta ->> 'fairness_key', u.ident)) & 63)::smallint
             ELSE NULL::smallint END                                                        AS lane_shard,
        CASE WHEN ctx.is_fair THEN COALESCE(u.smeta ->> 'fairness_key', u.ident) END        AS fairness_key,
        COALESCE(u.ctype, 'bin')                                                            AS content_type,
        u.payload                                                                           AS payload,
        u.hdrs                                                                              AS headers,
        u.smeta                                                                             AS system_meta,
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
        task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at, expires_at,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT
        i.id, i.created_at, ?, i.lane_shard, i.fairness_key, i.identifier,
        NULL, true, (SELECT replaceable FROM ctx),
        CASE WHEN i.run_at <= i.created_at THEN 0::smallint ELSE 2::smallint END,
        i.priority, i.run_at, i.expires_at,
        i.content_type, i.payload, i.headers, i.system_meta, i.parent_id, i.root_id
    FROM items i
    ORDER BY i.identifier ASC
    ON CONFLICT (topic_id, identifier) WHERE coalescable AND claims = 0 AND state IN (0, 2)
    DO UPDATE SET
        priority     = GREATEST(q.priority, EXCLUDED.priority),
        run_at       = LEAST(q.run_at, EXCLUDED.run_at),
        state        = CASE WHEN q.state = 0 OR LEAST(q.run_at, EXCLUDED.run_at) <= EXCLUDED.created_at THEN 0::smallint ELSE 2::smallint END,
        expires_at   = EXCLUDED.expires_at,
        content_type = EXCLUDED.content_type,
        payload      = EXCLUDED.payload,
        headers      = EXCLUDED.headers,
        system_meta  = EXCLUDED.system_meta,
        lane_shard   = EXCLUDED.lane_shard,
        fairness_key = EXCLUDED.fairness_key,
        parent_id    = COALESCE(EXCLUDED.parent_id, q.parent_id),
        root_id      = COALESCE(EXCLUDED.root_id, q.root_id)
    RETURNING q.task_id, q.identifier
)
SELECT i.idx, uq.task_id, (uq.task_id = i.id) AS inserted
FROM items i
JOIN upsert_queue uq ON uq.identifier = i.identifier
ORDER BY i.idx
