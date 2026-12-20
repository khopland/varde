WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
),
locked AS MATERIALIZED (
    SELECT q.task_id, u.reason, (q.cancel_requested_at IS NOT NULL) AS cancelled
    FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, claims, reason)
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
del_cancel AS (
    DELETE FROM varde.run_queue q
    USING locked l
    WHERE q.task_id = l.task_id
      AND l.cancelled
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
ins_cancel AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, (SELECT ts_now FROM ctx),
           d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM del_cancel d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
parked AS (
    UPDATE varde.run_queue q
    SET state          = 3::smallint,
        node_id        = NULL,
        suspend_reason = l.reason
    FROM locked l
    WHERE q.task_id = l.task_id
      AND NOT l.cancelled
    RETURNING q.task_id
)
SELECT ARRAY(SELECT p.task_id FROM parked p)     AS applied_ids,
       ARRAY(SELECT d.task_id FROM del_cancel d) AS cancelled_ids
