WITH ctx AS (
    -- No row when the topic is gone: the statement then inserts nothing and the caller resolves the name again
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           (t.ordering = 1) AS is_singular,
           (t.ordering = 2) AS is_fair,
           t.replaceable
    FROM varde.topic t
    WHERE t.id = ?
),
-- Counts the new members in before they exist, in the same transaction, so the batch cannot complete without them.
-- No row when the batch does not take tasks now (sealed, finished, cancelled or missing): nothing is inserted.
-- A member's own follow-ups may join its batch after it was sealed: the member is still pending, so it has not
-- completed.
bump AS (
    UPDATE varde.task_batch b
    SET total_count   = b.total_count + ?::int,
        pending_count = b.pending_count + ?::int
    WHERE b.batch_id = ?
      AND (b.state = 0 OR (b.state = 1 AND ?::boolean))
      AND EXISTS (SELECT 1 FROM ctx)
    RETURNING b.batch_id
)
INSERT INTO varde.run_queue (
    task_id, created_at, run_at, topic_id, state, priority, lane_shard, fairness_key, replaceable,
    expires_at, parent_id, root_id, identifier, content_type, payload, headers, system_meta, suspend_reason, batch_id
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
    COALESCE(v.smeta, '{}'::jsonb) || jsonb_build_object('batch_id', bump.batch_id::text),
    CASE WHEN v.suspended THEN v.suspend_reason ELSE NULL END,
    bump.batch_id
FROM ctx,
     bump,
     LATERAL (
         SELECT
             u.ident, u.ctype, u.payload, u.hdrs, u.smeta, u.prio, u.parent_id, u.root_id,
             COALESCE(u.suspended, false) AS suspended,
             u.suspend_reason,
             COALESCE(
                 u.rat,
                 CASE WHEN u.delay_us IS NOT NULL AND u.delay_us > 0
                      THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                      ELSE ctx.ts_now END
             ) AS run_at,
             COALESCE(
                 u.eat,
                 CASE WHEN u.ttl_us IS NOT NULL
                      THEN ctx.ts_now + (u.ttl_us * interval '1 microsecond')
                      ELSE NULL::timestamptz END
             ) AS expires_at
         FROM unnest(?::text[], ?::text[], ?::bytea[], ?::jsonb[], ?::jsonb[], ?::int2[], ?::timestamptz[], ?::bigint[],
                     ?::timestamptz[], ?::bigint[], ?::bigint[], ?::bigint[], ?::boolean[], ?::text[])
              WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, suspended, suspend_reason, ord)
         ORDER BY u.ord
     ) v
RETURNING task_id
