WITH active_idents AS MATERIALIZED (
    SELECT a.identifier
    FROM varde.run_queue a
    WHERE a.topic_id = ?
      AND a.lane_shard = ANY(?::smallint[])
      AND a.state = 1
      AND a.lane_shard IS NOT NULL
      AND a.fairness_key IS NULL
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
shard_candidates AS (
    SELECT ls.ord, q.task_id, q.identifier, q.priority
    FROM unnest(?::smallint[]) WITH ORDINALITY AS ls(shard, ord)
    CROSS JOIN LATERAL (
        SELECT q.task_id, q.identifier, q.priority
        FROM varde.run_queue q
        WHERE q.topic_id = ?
          AND q.lane_shard = ls.shard
          AND q.state = 0
          AND q.lane_shard IS NOT NULL
          AND q.fairness_key IS NULL
          AND NOT EXISTS (SELECT 1 FROM active_idents a WHERE a.identifier = q.identifier)
          AND (
              NOT (SELECT any_waiting FROM has_waiting)
              OR NOT EXISTS (
                  SELECT 1 FROM varde.run_queue r
                  WHERE r.topic_id = ?
                    AND r.identifier = q.identifier
                    AND r.state = 2
                    AND r.claims > 0
                    AND r.lane_shard IS NOT NULL
                    AND r.fairness_key IS NULL
                    AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
              )
          )
          {{lane_blocking_predicates}}
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT ?
    ) q
),
heads AS (
    SELECT DISTINCT ON (sc.identifier) sc.ord, sc.task_id, sc.priority
    FROM shard_candidates sc
    ORDER BY sc.identifier, sc.ord ASC, sc.priority DESC, sc.task_id ASC
),
picked AS (
    SELECT q.task_id
    FROM heads h
    JOIN varde.run_queue q ON q.task_id = h.task_id
    WHERE q.state = 0
      AND EXISTS (
          SELECT 1 FROM varde.topic t
          WHERE t.id = ?
            AND t.paused_at IS NULL
            AND t.lane_blocking = {{lane_blocking}}
      )
    ORDER BY h.ord ASC, h.priority DESC, q.task_id ASC
    LIMIT ?
    FOR UPDATE OF q SKIP LOCKED
),
claimed AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = ?,
        claims  = q.claims + 1
    WHERE q.task_id = ANY (ARRAY(SELECT p.task_id FROM picked p))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
)
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
FROM claimed c
