shard_candidates AS MATERIALIZED (
    SELECT sc.tid, sc.task_id, sc.identifier, sc.priority
    FROM owned o
    CROSS JOIN LATERAL (
        SELECT q.ctid AS tid, q.task_id, q.identifier, q.priority
        FROM varde.run_queue q
        WHERE q.topic_id = ?
          AND q.lane_shard = o.lane_shard
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
          AND q.fairness_key IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM active_idents ai WHERE ai.identifier = q.identifier
          )
          AND (
              NOT (SELECT hw.any_waiting FROM has_waiting hw)
              OR NOT EXISTS (
                  SELECT 1 FROM varde.run_queue r
                  WHERE r.topic_id = ?
                    AND r.identifier = q.identifier
                    AND r.state = 2
                    AND r.claims > 0
                    AND r.lane_shard IS NOT NULL
                    AND r.fairness_key IS NULL
                    AND (r.priority > q.priority
                         OR (r.priority = q.priority AND r.task_id < q.task_id))
              )
          )
          {{lane_blocking_predicates}}
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT ?
    ) sc
),
heads AS MATERIALIZED (
    SELECT DISTINCT ON (sc.identifier) sc.tid, sc.task_id, sc.priority
    FROM shard_candidates sc
    ORDER BY sc.identifier, sc.priority DESC, sc.task_id ASC
),
claimer AS (
    SELECT ?::int AS max_rows, ?::bigint AS node_id
),
picked AS MATERIALIZED (
    SELECT q.ctid AS tid, q.task_id
    FROM heads h
    JOIN varde.run_queue q ON q.ctid = h.tid
    WHERE q.state = 0
    ORDER BY h.priority DESC, h.task_id ASC
    LIMIT (SELECT cr.max_rows FROM claimer cr)
    FOR UPDATE OF q SKIP LOCKED
),
picked_moved AS MATERIALIZED (
    SELECT q.task_id
    FROM heads h
    JOIN varde.run_queue q ON q.task_id = h.task_id
    WHERE q.state = 0
      AND h.task_id <> ALL (ARRAY(SELECT p.task_id FROM picked p))
    ORDER BY h.priority DESC, h.task_id ASC
    LIMIT (SELECT cr.max_rows FROM claimer cr) - (SELECT count(*) FROM picked)
    FOR UPDATE OF q SKIP LOCKED
),
claimed_in_place AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = (SELECT cr.node_id FROM claimer cr),
        claims  = q.claims + 1
    WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
claimed_moved AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = (SELECT cr.node_id FROM claimer cr),
        claims  = q.claims + 1
    WHERE q.task_id = ANY (ARRAY(
        SELECT p.task_id FROM picked p
        WHERE p.task_id <> ALL (ARRAY(SELECT cp.task_id FROM claimed_in_place cp))
        UNION ALL
        SELECT pm.task_id FROM picked_moved pm
    ))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
claimed AS (
    SELECT * FROM claimed_in_place
    UNION ALL
    SELECT * FROM claimed_moved
)
