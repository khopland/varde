fair_claimer AS (
    SELECT ?::int AS topic_id, ?::text AS cursor, ?::int AS keys_per_shard, ?::int AS max_rows, ?::bigint AS node_id
),
-- The distinct ready keys of each owned shard, by a loose index scan of run_queue_fair_ready_idx: one index descent
-- per key, however many tasks a key has waiting. Keys after the cursor come first, then the scan wraps around, so
-- shards with more ready keys than keys_per_shard still serve every key in turn.
fair_keys AS MATERIALIZED (
    SELECT o.lane_shard, k.fairness_key, k.wrapped
    FROM owned o
    CROSS JOIN LATERAL (
        WITH RECURSIVE after_cursor(fairness_key) AS (
            (SELECT q.fairness_key
             FROM varde.run_queue q
             WHERE q.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
               AND q.lane_shard = o.lane_shard
               AND q.state = 0
               AND q.fairness_key IS NOT NULL
               AND q.fairness_key > (SELECT fc.cursor FROM fair_claimer fc)
             ORDER BY q.fairness_key
             LIMIT 1)
            UNION ALL
            SELECT (SELECT q.fairness_key
                    FROM varde.run_queue q
                    WHERE q.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
                      AND q.lane_shard = o.lane_shard
                      AND q.state = 0
                      AND q.fairness_key IS NOT NULL
                      AND q.fairness_key > ac.fairness_key
                    ORDER BY q.fairness_key
                    LIMIT 1)
            FROM after_cursor ac
            WHERE ac.fairness_key IS NOT NULL
        ),
        from_start(fairness_key) AS (
            (SELECT q.fairness_key
             FROM varde.run_queue q
             WHERE q.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
               AND q.lane_shard = o.lane_shard
               AND q.state = 0
               AND q.fairness_key IS NOT NULL
               AND q.fairness_key <= (SELECT fc.cursor FROM fair_claimer fc)
             ORDER BY q.fairness_key
             LIMIT 1)
            UNION ALL
            SELECT (SELECT q.fairness_key
                    FROM varde.run_queue q
                    WHERE q.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
                      AND q.lane_shard = o.lane_shard
                      AND q.state = 0
                      AND q.fairness_key IS NOT NULL
                      AND q.fairness_key > fs.fairness_key
                      AND q.fairness_key <= (SELECT fc.cursor FROM fair_claimer fc)
                    ORDER BY q.fairness_key
                    LIMIT 1)
            FROM from_start fs
            WHERE fs.fairness_key IS NOT NULL
        )
        SELECT w.fairness_key, w.wrapped
        FROM (
            SELECT ac.fairness_key, 0::smallint AS wrapped FROM after_cursor ac WHERE ac.fairness_key IS NOT NULL
            UNION ALL
            SELECT fs.fairness_key, 1::smallint AS wrapped FROM from_start fs WHERE fs.fairness_key IS NOT NULL
        ) w
        LIMIT (SELECT fc.keys_per_shard FROM fair_claimer fc)
    ) k
),
-- How many tasks of each key run now, across the cluster
fair_load AS MATERIALIZED (
    SELECT fk.lane_shard, fk.fairness_key,
           (SELECT count(*)::int
            FROM varde.run_queue a
            WHERE a.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
              AND a.lane_shard = fk.lane_shard
              AND a.fairness_key = fk.fairness_key
              AND a.state = 1
              AND a.fairness_key IS NOT NULL
              {{active_exclusion}}) AS active
    FROM fair_keys fk
),
-- Each key's first tasks, as many as its limit leaves room for. A task's load is the number of its key's tasks that
-- would run with it, so taking the lowest loads first gives idle keys a turn before busy ones get another.
fair_candidates AS MATERIALIZED (
    SELECT c.tid, c.task_id, c.priority, fl.lane_shard, fl.fairness_key, fl.active + c.rn AS load
    FROM fair_load fl
    CROSS JOIN LATERAL (
        SELECT q.ctid AS tid, q.task_id, q.priority,
               row_number() OVER (ORDER BY q.priority DESC, q.task_id ASC)::int AS rn
        FROM varde.run_queue q
        WHERE q.topic_id = (SELECT fc.topic_id FROM fair_claimer fc)
          AND q.lane_shard = fl.lane_shard
          AND q.fairness_key = fl.fairness_key
          AND q.state = 0
          AND q.fairness_key IS NOT NULL
        ORDER BY q.priority DESC, q.task_id ASC
        LIMIT GREATEST(0, LEAST(
            (SELECT fc.max_rows FROM fair_claimer fc),
            COALESCE((SELECT cx.max_per_key FROM ctx cx) - fl.active, (SELECT fc.max_rows FROM fair_claimer fc))))
    ) c
),
-- The ANY (ARRAY(...)) here and in picked_moved repeats the join, to keep the planner off a scan of run_queue: with
-- few fairness keys it expects each to yield a large share of the table, and hashes all of it to join a few rows.
picked AS MATERIALIZED (
    SELECT q.ctid AS tid, q.task_id
    FROM fair_candidates fcd
    JOIN varde.run_queue q ON q.ctid = fcd.tid
    WHERE q.ctid = ANY (ARRAY(SELECT x.tid FROM fair_candidates x))
      AND q.state = 0
      AND q.lane_shard = fcd.lane_shard
      AND q.fairness_key = fcd.fairness_key
    ORDER BY fcd.load ASC, fcd.priority DESC, fcd.task_id ASC
    LIMIT (SELECT fc.max_rows FROM fair_claimer fc)
    FOR UPDATE OF q SKIP LOCKED
),
picked_moved AS MATERIALIZED (
    SELECT q.task_id
    FROM fair_candidates fcd
    JOIN varde.run_queue q ON q.task_id = fcd.task_id
    WHERE q.task_id = ANY (ARRAY(SELECT x.task_id FROM fair_candidates x))
      AND q.state = 0
      AND q.lane_shard = fcd.lane_shard
      AND q.fairness_key = fcd.fairness_key
      AND fcd.task_id <> ALL (ARRAY(SELECT p.task_id FROM picked p))
    ORDER BY fcd.load ASC, fcd.priority DESC, fcd.task_id ASC
    LIMIT (SELECT fc.max_rows FROM fair_claimer fc) - (SELECT count(*) FROM picked)
    FOR UPDATE OF q SKIP LOCKED
),
claimed_in_place AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = (SELECT fc.node_id FROM fair_claimer fc),
        claims  = q.claims + 1
    WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
claimed_moved AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = (SELECT fc.node_id FROM fair_claimer fc),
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
