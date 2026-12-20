WITH ts AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
),
ctx AS (
    SELECT
        t.ordering,
        t.max_concurrency_per_key AS max_per_key,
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
-- The shards this node leases, as for SINGULAR: FOR SHARE and the epoch fence out claims from a stale snapshot
owned AS MATERIALIZED (
    SELECT ss.lane_shard
    FROM unnest(?::smallint[], ?::bigint[]) AS u(shard, epoch)
    JOIN varde.singular_shard ss
      ON ss.topic_id = ? AND ss.lane_shard = u.shard
    WHERE ss.node_id = ?
      AND ss.epoch = u.epoch
      AND ss.lease_until > (SELECT ts.wall_now FROM ts)
      AND COALESCE((SELECT c.can_claim AND c.ordering = 2 FROM ctx c), false)
    ORDER BY ss.lane_shard ASC
    FOR SHARE OF ss
),
{{pick_and_claim}}
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id,
       0::bigint AS owned_mask, false AS can_claim,
       0::smallint AS actual_ordering, false AS record_succeeded,
       0::smallint AS actual_lane_blocking,
       NULL::text AS last_scanned_key
FROM claimed c
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
       COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
       COALESCE((SELECT cx.can_claim FROM ctx cx), false),
       COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
       COALESCE((SELECT cx.record_succeeded FROM ctx cx), false),
       0::smallint,
       (SELECT fk.fairness_key FROM fair_keys fk ORDER BY fk.wrapped DESC, fk.fairness_key DESC LIMIT 1)
