WITH ts AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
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
        )) AS can_claim
    FROM varde.topic t
    WHERE t.id = ?
),
uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
done_locked AS MATERIALIZED (
    SELECT q.ctid AS tid, q.task_id
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
gate AS MATERIALIZED (
    SELECT
        (SELECT count(*)::int FROM done_locked) AS matched,
        ?::int AS expected,
        COALESCE((SELECT NOT c.record_succeeded FROM ctx c), false) AS lean_ok
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
      AND q.ctid = ANY (ARRAY(SELECT dl.tid FROM done_locked dl))
    RETURNING q.task_id
),
-- Rows updated after this statement's snapshot (a cancel request, say) have a ctid it cannot see
del_moved AS (
    DELETE FROM varde.run_queue q
    WHERE (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
      AND q.task_id = ANY (ARRAY(
          SELECT dl.task_id FROM done_locked dl
          WHERE dl.task_id <> ALL (ARRAY(SELECT d.task_id FROM del d))
      ))
),
owned AS MATERIALIZED (
    SELECT ss.lane_shard
    FROM unnest(?::smallint[], ?::bigint[]) AS u(shard, epoch)
    JOIN varde.singular_shard ss
      ON ss.topic_id = ? AND ss.lane_shard = u.shard
    WHERE ss.node_id = ?
      AND ss.epoch = u.epoch
      AND ss.lease_until > (SELECT ts.wall_now FROM ts)
      AND (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
      AND COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.lane_blocking = {{lane_blocking}} FROM ctx c), false)
    ORDER BY ss.lane_shard ASC
    FOR SHARE OF ss
),
active_idents AS MATERIALIZED (
    SELECT a.identifier
    FROM varde.run_queue a
    WHERE a.topic_id = ?
      AND a.lane_shard = ANY (ARRAY(SELECT o.lane_shard FROM owned o))
      AND a.state = 1
      AND a.lane_shard IS NOT NULL
      AND a.fairness_key IS NULL
      AND NOT EXISTS (SELECT 1 FROM del d WHERE d.task_id = a.task_id)
),
has_waiting AS (
    SELECT EXISTS (
        SELECT 1 FROM varde.run_queue r
        WHERE r.topic_id = ?
          AND r.state = 2
          AND r.claims > 0
          AND r.lane_shard IS NOT NULL
          AND r.fairness_key IS NULL
    ) AS any_waiting
),
{{pick_and_claim}}
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id,
       0::bigint AS owned_mask, false AS can_claim,
       0::smallint AS actual_ordering, false AS record_succeeded,
       0::int AS done_count, false AS lean_ok,
       0::smallint AS actual_lane_blocking
FROM claimed c
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
       COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
       COALESCE((SELECT cx.can_claim FROM ctx cx), false),
       COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
       COALESCE((SELECT cx.record_succeeded FROM ctx cx), false),
       (SELECT g.matched FROM gate g),
       (SELECT g.lean_ok FROM gate g),
       COALESCE((SELECT cx.lane_blocking FROM ctx cx), 0::smallint)
