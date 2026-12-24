WITH RECURSIVE {{> claim/context}},
{{> claim/urgent}},
-- Visits some keys in order, starting after the last one visited, until it found enough keys that run nothing
walk(lane_key, priority, task_id, active, idle, visited) AS (
    SELECT :cursor::text COLLATE "C", 0::smallint, 0::bigint, 0, 0, 0 FROM ctx
    UNION ALL
    SELECT g.lane_key, g.priority, g.task_id, g.active, w.idle + (g.active = 0)::int, w.visited + 1
    FROM walk w,
         LATERAL (
             SELECT h.lane_key, h.priority, h.task_id, {{> claim/fair_active}} AS active
             FROM (SELECT q.lane_key, q.priority, q.task_id
                   FROM varde.run_queue q
                   WHERE q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL
                     AND q.lane_key > w.lane_key {{after}}
                   ORDER BY q.lane_key, q.priority DESC, q.task_id
                   LIMIT 1) h
             OFFSET 0 -- keeps the count from being computed for each use
         ) g
    WHERE w.idle < :limit::int AND w.visited < :visit::int
),
-- With a cap, one claim at a time may take a key. run_queue_lane_uq guards the cap: running tasks take slots 1 to cap.
candidate AS MATERIALIZED (
    SELECT k.*, CASE WHEN ctx.cap IS NULL THEN true
                     WHEN k.active < ctx.cap THEN pg_try_advisory_xact_lock(1001, hashtext(k.lane_key) # :topic::int) END AS free
    FROM ctx, (SELECT w.lane_key, w.priority, w.task_id, w.active FROM walk w WHERE w.visited > 0
               UNION
               SELECT h.lane_key, h.priority, h.task_id, {{> claim/fair_active}} FROM urgent h) k
),
-- Shares the limit out so that the keys with the fewest running tasks catch up with the others first
line AS (
    SELECT c.lane_key, c.active, row_number() OVER o AS place, sum(c.active) OVER o AS running
    FROM candidate c
    WHERE c.free
    WINDOW o AS (ORDER BY c.active, c.priority DESC, c.task_id ROWS UNBOUNDED PRECEDING)
),
level AS MATERIALIZED (
    SELECT count(*) AS keys, max(l.running) + :limit::int AS total FROM line l WHERE l.place * l.active - l.running < :limit::int
),
share AS MATERIALIZED (
    SELECT l.lane_key, l.active, ctx.cap, a.total / a.keys - l.active + (l.place <= a.total % a.keys)::int AS tasks
    FROM level a, ctx, line l
    WHERE l.place <= a.keys
),
picked AS MATERIALIZED (
    SELECT s.lane_key, o.tid, o.task_id, row_number() OVER (PARTITION BY s.lane_key ORDER BY o.priority DESC, o.task_id) AS turn
    FROM share s,
         LATERAL (
             SELECT q.ctid AS tid, q.priority, q.task_id
             FROM varde.run_queue q
             WHERE q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL AND q.lane_key = s.lane_key
             ORDER BY q.priority DESC, q.task_id
             LIMIT LEAST(s.tasks, s.cap - s.active)
             FOR UPDATE SKIP LOCKED
         ) o
),
slots AS MATERIALIZED (
    SELECT s.lane_key,
           ARRAY(SELECT n.slot FROM generate_series(1, LEAST(s.cap, s.active + s.tasks)) AS n(slot)
                 WHERE NOT EXISTS (SELECT 1 FROM varde.run_queue b
                                   WHERE b.topic_id = :topic::int AND b.lane_key = s.lane_key AND b.lane_slot = n.slot)
                 ORDER BY n.slot) AS open
    FROM share s
    WHERE s.cap IS NOT NULL
),
claimed AS (
    UPDATE varde.run_queue q
    SET node_id = :node::bigint, claims = q.claims + 1, stage = 1, coalescable = false,
        lane_slot = COALESCE((SELECT s.open[p.turn] FROM slots s WHERE s.lane_key = p.lane_key), -p.task_id)
    FROM picked p
    WHERE q.ctid = p.tid
    RETURNING {{> claim/columns}}
)
SELECT c.*, v.cursor, v.took,
       -- A key that filled its share may have more, and so may one that another claim was busy with
       v.ended AND ((SELECT count(*) FROM picked p) = :limit::int OR NOT EXISTS (
           SELECT 1
           FROM candidate k
           LEFT JOIN share s ON s.lane_key = k.lane_key,
                LATERAL (SELECT count(*) AS tasks FROM picked p WHERE p.lane_key = k.lane_key) got
           WHERE NOT k.free OR (k.free AND got.tasks >= COALESCE(s.tasks, 0)
                                AND k.active + got.tasks < COALESCE((SELECT ctx.cap FROM ctx), 2147483647)))) AS ended
FROM (SELECT max(w.lane_key) AS cursor, COALESCE(max(w.idle) < :limit::int AND max(w.visited) < :visit::int, true) AS ended,
             {{> claim/took}}
      FROM walk w) v
LEFT JOIN claimed c ON true
