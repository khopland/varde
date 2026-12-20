WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now,
           (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
),
ctx AS (
    SELECT
        t.ordering,
        t.lane_blocking,
        (t.succeeded_retention_days > 0) AS record_succeeded,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (SELECT ts.wall_now FROM ts)
        )) AS can_claim,
        ((SELECT q0.lane_shard FROM varde.run_queue q0
          WHERE q0.topic_id = t.id
            AND q0.state = 0
            AND q0.lane_shard IS NOT NULL
            AND q0.fairness_key IS NULL
          ORDER BY q0.lane_shard ASC
          LIMIT 1) IS NOT NULL) AS has_ready
    FROM varde.topic t
    WHERE t.id = ?
),
uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
locked AS MATERIALIZED (
    SELECT q.task_id
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
gate AS MATERIALIZED (
    SELECT (SELECT count(*)::int FROM locked) AS matched, ?::int AS expected
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE (SELECT g.matched = g.expected FROM gate g)
      AND q.task_id = ANY (ARRAY(SELECT l.task_id FROM locked l))
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
ins_done AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
           d.topic_id, d.identifier, 1, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM del d
    WHERE (SELECT c.record_succeeded FROM ctx c)
),
locked_shards AS MATERIALIZED (
    SELECT g.o AS off, ss.topic_id, ss.lane_shard
    FROM generate_series(
        0,
        CASE WHEN (SELECT gt.matched = gt.expected FROM gate gt)
              AND COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.has_ready FROM ctx c), false)
             THEN 63 ELSE -1 END
    ) AS g(o)
    CROSS JOIN LATERAL (SELECT ((? + g.o) & 63)::smallint AS s) AS sh
    JOIN varde.singular_shard ss
      ON ss.topic_id = ? AND ss.lane_shard = sh.s
    CROSS JOIN LATERAL (
        SELECT 1 AS has_work
        FROM varde.run_queue q
        WHERE q.topic_id = ?
          AND q.lane_shard = sh.s
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
          AND q.fairness_key IS NULL
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT 1
    ) w
    WHERE w.has_work = 1
    LIMIT ?
    FOR UPDATE OF ss SKIP LOCKED
),
upd_shards AS (
    UPDATE varde.singular_shard ss
    SET node_id     = ?,
        lease_until = (SELECT ts.wall_now FROM ts) + interval '15 seconds',
        epoch       = ss.epoch + 1
    FROM locked_shards ls
    WHERE ss.topic_id = ls.topic_id
      AND ss.lane_shard = ls.lane_shard
    RETURNING ls.off, ss.lane_shard
)
SELECT
    gt.matched AS done_count,
    c.ordering,
    c.can_claim,
    ts.tx_now,
    COALESCE((SELECT array_agg(us.lane_shard ORDER BY us.off) FROM upd_shards us), '{}'::smallint[]) AS shards,
    COALESCE((SELECT max(us.off) FROM upd_shards us), -1) AS last_off,
    COALESCE(c.record_succeeded, false) AS record_succeeded,
    COALESCE(c.lane_blocking, 0::smallint) AS lane_blocking
FROM gate gt
CROSS JOIN ts
LEFT JOIN ctx c ON true
