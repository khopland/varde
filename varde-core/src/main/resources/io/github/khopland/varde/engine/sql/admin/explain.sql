-- What a queued task waits for, by the rules of the claims (claim/*.sql): a row for each reason, the ones that hold back
-- the most first. No row if the task is not queued.
WITH q AS MATERIALIZED (
    SELECT q.*, q.task_id - (q.priority::bigint << 47) AS place, t.name AS topic, t.ordering, t.lane_blocking,
           t.max_concurrency_per_key AS cap, t.paused_at, t.paused_by, t.paused_reason,
           q.node_id IS NULL AND q.stage = 0 AS ready
    FROM varde.run_queue q
    JOIN varde.topic t ON t.id = q.topic_id
    WHERE q.task_id = :task::bigint
)
SELECT q.topic, q.ready, r.*
FROM q,
     LATERAL (
         SELECT CASE WHEN n.stopped_at IS NULL AND n.expires_at > :clock THEN 'RUNNING' ELSE 'NODE_LOST' END AS cause,
                NULL::bigint AS task, n.expires_at AS at, q.claims::bigint AS number, n.name AS node, NULL::text AS detail
         FROM (SELECT) one
         LEFT JOIN varde.node n ON n.id = q.node_id
         WHERE q.node_id IS NOT NULL
         UNION ALL
         SELECT 'SUSPENDED', NULL, NULL, 0, NULL, q.suspend_reason WHERE q.stage = 3
         UNION ALL
         SELECT 'TOPIC_PAUSED', NULL, q.paused_at, 0, q.paused_by, q.paused_reason WHERE q.node_id IS NULL AND q.paused_at IS NOT NULL
         UNION ALL
         -- As in topic/unhandled.sql
         SELECT CASE WHEN count(*) = 0 THEN 'NO_NODE' ELSE 'NO_HANDLER' END, NULL, NULL, 0, NULL, NULL
         FROM varde.node n
         WHERE q.node_id IS NULL AND n.stopped_at IS NULL AND n.expires_at > :clock
         HAVING q.node_id IS NULL AND count(*) FILTER (WHERE n.topics IS NULL OR q.topic_id = ANY (n.topics)) = 0
         UNION ALL
         SELECT 'SCHEDULED', NULL, q.run_at, q.failures, NULL, q.suspend_reason WHERE q.node_id IS NULL AND q.stage = 2
         UNION ALL
         -- As in claim/singular_free.sql
         SELECT CASE b.stage WHEN 1 THEN 'KEY_RUNNING' WHEN 2 THEN 'KEY_RETRYING' ELSE 'KEY_SUSPENDED' END, b.task_id, b.run_at, 0,
                (SELECT n.name FROM varde.node n WHERE n.id = b.node_id), b.suspend_reason
         FROM varde.run_queue b
         WHERE q.ready AND q.ordering = 1 AND b.topic_id = q.topic_id AND b.lane_key = q.lane_key AND b.lane_slot IS NOT NULL
           AND (b.stage = 1
                OR (b.stage = 2 AND (b.priority > q.priority OR (b.priority = q.priority AND b.task_id < q.task_id)))
                OR (b.stage = 3 AND q.lane_blocking = 2))
         UNION ALL
         SELECT 'KEY_DEAD_LETTER', min(d.task_id), NULL, count(*), NULL, NULL
         FROM varde.task_outcome d
         WHERE q.ready AND q.lane_blocking > 0 AND d.topic_id = q.topic_id AND d.outcome = 6 AND d.identifier = q.lane_key
         HAVING count(*) > 0
         UNION ALL
         SELECT 'KEY_LIMIT', NULL, NULL, count(*), NULL, NULL
         FROM varde.run_queue b
         WHERE q.ready AND q.ordering = 2 AND b.topic_id = q.topic_id AND b.lane_key = q.lane_key AND b.lane_slot IS NOT NULL
         HAVING count(*) >= q.cap
         UNION ALL
         SELECT 'KEY_QUEUE', min(b.task_id), NULL, count(*), NULL, NULL
         FROM (SELECT b.task_id
               FROM varde.run_queue b
               WHERE q.ready AND b.topic_id = q.topic_id AND b.stage = 0 AND b.lane_key IS NOT NULL AND b.lane_key = q.lane_key
                 AND (b.priority > q.priority OR (b.priority = q.priority AND b.task_id < q.task_id))
               LIMIT :most::int) b
         HAVING count(*) > 0
         UNION ALL
         SELECT 'QUEUE', min(b.task_id), NULL, count(*), NULL, NULL
         FROM (SELECT b.task_id
               FROM varde.run_queue b
               WHERE q.ready AND q.lane_key IS NULL AND b.topic_id = q.topic_id AND b.stage = 0 AND b.lane_key IS NULL
                 AND b.node_id IS NULL AND b.task_id - (b.priority::bigint << 47) < q.place
               LIMIT :most::int) b
         HAVING count(*) > 0
         UNION ALL
         SELECT 'NOTHING', NULL, NULL, 0, NULL, NULL
     ) r
