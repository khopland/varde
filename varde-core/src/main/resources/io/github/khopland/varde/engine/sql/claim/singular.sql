WITH RECURSIVE {{> claim/context}},
{{> claim/urgent}},
-- Visits the keys in order, starting after the last one visited, until it found enough free ones
walk(lane_key, tid, free, found, visited) AS (
    SELECT :cursor::text COLLATE "C", NULL::tid, false, 0, 0 FROM ctx
    UNION ALL
    SELECT g.lane_key, g.tid, g.free, w.found + g.free::int, w.visited + 1
    FROM walk w,
         LATERAL (
             SELECT h.lane_key, h.tid, {{> claim/singular_free}} AS free
             FROM (SELECT q.lane_key, q.ctid AS tid, q.priority, q.task_id
                   FROM varde.run_queue q
                   WHERE q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL
                     AND q.lane_key > w.lane_key {{after}}
                   ORDER BY q.lane_key, q.priority DESC, q.task_id
                   LIMIT 1) {{h}}
         ) g
    WHERE w.found < :limit::int AND w.visited < :visit::int
),
picked AS MATERIALIZED (
    SELECT q.ctid AS tid
    FROM varde.run_queue q
    WHERE q.ctid = ANY (ARRAY(
              (SELECT h.tid FROM urgent {{h}} WHERE {{> claim/singular_free}} ORDER BY h.priority DESC, h.task_id)
              UNION ALL
              (SELECT w.tid FROM walk w WHERE w.free AND w.lane_key <> ALL (ARRAY(SELECT h.lane_key FROM urgent h)))
              LIMIT :limit::int))
      AND q.stage = 0
    FOR UPDATE SKIP LOCKED
),
claimed AS (
    UPDATE varde.run_queue q
    SET node_id = :node::bigint, claims = q.claims + 1, stage = 1, lane_slot = 0, coalescable = false
    WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
    RETURNING {{> claim/columns}}
)
SELECT c.*, v.cursor, v.ended, v.took
FROM (SELECT max(w.lane_key) AS cursor, COALESCE(max(w.found) < :limit::int AND max(w.visited) < :visit::int, true) AS ended,
             {{> claim/took}},
             -- For lane_check.sql
             set_config('varde.claimed', ARRAY(SELECT c.task_id FROM claimed c)::text, true)
      FROM walk w) v
LEFT JOIN claimed c ON true
