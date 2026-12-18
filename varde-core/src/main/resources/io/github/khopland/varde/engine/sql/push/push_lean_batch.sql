WITH ctx AS (
    -- No row when the topic is gone: the statement then inserts nothing and the caller resolves the name again
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           (t.ordering = 1) AS is_singular,
           t.replaceable
    FROM varde.topic t
    WHERE t.id = ?
)
INSERT INTO varde.run_queue (
    task_id, created_at, run_at, topic_id, state, lane_shard, replaceable,
    identifier, content_type, payload
)
SELECT
    nextval('varde.task_id_seq'),
    ctx.ts_now,
    ctx.ts_now,
    ?,
    0::smallint,
    CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint ELSE NULL::smallint END,
    ctx.replaceable,
    u.ident,
    COALESCE(u.ctype, 'bin'),
    u.payload
FROM ctx,
     unnest(?::text[], ?::text[], ?::bytea[]) AS u(ident, ctype, payload)
RETURNING task_id
