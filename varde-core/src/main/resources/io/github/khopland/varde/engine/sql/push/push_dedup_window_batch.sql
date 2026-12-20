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
        u.dkey                                                                              AS dedup_key,
        ctx.ts_now + (u.window_us * interval '1 microsecond')                               AS window_ends_at,
        COALESCE(u.ctype, 'bin')                                                            AS content_type,
        u.payload                                                                           AS payload,
        u.hdrs                                                                              AS headers,
        u.smeta                                                                             AS system_meta,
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
        )                                                                                   AS expires_at,
        COALESCE(u.suspended, false)                                                        AS suspended,
        u.suspend_reason                                                                    AS suspend_reason
    FROM ctx,
         unnest(?::text[], ?::text[], ?::text[], ?::bytea[], ?::jsonb[], ?::jsonb[], ?::int2[], ?::timestamptz[],
                ?::bigint[], ?::timestamptz[], ?::bigint[], ?::bigint[], ?::bigint[], ?::boolean[], ?::text[],
                ?::bigint[])
         WITH ORDINALITY AS u(ident, dkey, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id,
                              root_id, suspended, suspend_reason, window_us, ord)
),
-- Claims each key's window: a new row, or a row whose window has ended. A key whose window is still open returns
-- no row, and its push is deduplicated. A key with a queued or running task keeps its window as it is: that task
-- deduplicates the push, as with dedupKey(key). Keys are claimed in canonical order, so concurrent batches never
-- deadlock; a concurrent claim of the same key waits for this transaction and then sees its window.
claimed AS (
    INSERT INTO varde.dedup_window AS w (topic_id, dedup_key, expires_at, task_id)
    SELECT ?, i.dedup_key, i.window_ends_at, i.id
    FROM items i
    WHERE NOT EXISTS (
        SELECT 1 FROM varde.run_queue q
        WHERE q.topic_id = ? AND q.dedup_key = i.dedup_key AND q.dedup_key IS NOT NULL
    )
    ORDER BY i.dedup_key ASC
    ON CONFLICT (topic_id, dedup_key) DO UPDATE
        SET expires_at = EXCLUDED.expires_at,
            task_id = EXCLUDED.task_id
        WHERE w.expires_at <= (SELECT ctx.ts_now FROM ctx)
    RETURNING w.dedup_key
),
ins_queue AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at, expires_at,
        content_type, payload, headers, system_meta, parent_id, root_id, suspend_reason
    )
    SELECT
        id, created_at, ?, lane_shard, fairness_key, identifier,
        dedup_key, false, (SELECT replaceable FROM ctx),
        CASE WHEN suspended THEN 3::smallint WHEN run_at <= created_at THEN 0::smallint ELSE 2::smallint END,
        priority, run_at, expires_at,
        content_type, payload, headers, system_meta, parent_id, root_id,
        CASE WHEN suspended THEN suspend_reason ELSE NULL END
    FROM items
    WHERE dedup_key IN (SELECT c.dedup_key FROM claimed c)
    ORDER BY dedup_key ASC
    ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
    RETURNING task_id, dedup_key
)
-- A deduplicated push reports the task holding its key: the queued or running one, else an open window's.
-- phantom_task_id is non-zero only on the rare race where claimed took the window while a concurrent plain
-- dedupKey(key) push beat ins_queue into run_queue; the caller deletes that uncommitted window row before commit.
SELECT
    i.idx,
    COALESCE(iq.task_id, existing.task_id, w.task_id, 0::bigint) AS task_id,
    (iq.task_id IS NOT NULL) AS inserted,
    CASE WHEN c.dedup_key IS NOT NULL AND iq.task_id IS NULL THEN i.id ELSE 0::bigint END AS phantom_task_id
FROM items i
LEFT JOIN claimed c ON c.dedup_key = i.dedup_key
LEFT JOIN ins_queue iq ON iq.task_id = i.id
LEFT JOIN varde.run_queue existing
       ON iq.task_id IS NULL
      AND existing.topic_id = ?
      AND existing.dedup_key = i.dedup_key
      AND existing.dedup_key IS NOT NULL
LEFT JOIN varde.dedup_window w
       ON iq.task_id IS NULL
      AND w.topic_id = ?
      AND w.dedup_key = i.dedup_key
      AND w.expires_at > (SELECT ctx.ts_now FROM ctx)
ORDER BY i.idx
