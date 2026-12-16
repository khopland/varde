WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           COALESCE((SELECT ordering = 1 FROM varde.topic WHERE id = ?), false) AS is_singular
)
INSERT INTO varde.run_queue (
    task_id, created_at, run_at, topic_id, state, lane_shard,
    identifier, content_type, payload
)
SELECT
    nextval('varde.task_id_seq'),
    ctx.ts_now,
    ctx.ts_now,
    ?,
    0::smallint,
    CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint ELSE NULL::smallint END,
    u.ident,
    COALESCE(u.ctype, 'bin'),
    u.payload
FROM ctx,
     unnest(?::text[], ?::text[], ?::bytea[]) AS u(ident, ctype, payload)
RETURNING task_id
