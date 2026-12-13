WITH rq AS (
    SELECT q.task_id AS id,
           tp.name AS topic,
           q.identifier,
           CASE q.state
               WHEN 0 THEN 'ready'
               WHEN 1 THEN 'active'
               WHEN 2 THEN 'scheduled'
               WHEN 3 THEN 'held'
               ELSE 'unknown'
           END AS state,
           q.claims,
           q.failures,
           q.created_at,
           NULL::timestamptz AS completed_at,
           NULL::text AS last_error,
           CASE WHEN q.state = 1 THEN q.progress END AS progress,
           CASE WHEN q.state = 1 THEN q.progress_message END AS progress_message
    FROM varde.run_queue q
    JOIN varde.topic tp ON tp.id = q.topic_id
    WHERE q.identifier = ?
    ORDER BY q.task_id DESC
    LIMIT ?
),
rq_full AS (
    SELECT r.id, r.topic, r.identifier, r.state, r.claims, r.failures,
           b.parent_id, b.root_id, r.created_at, r.completed_at,
           r.last_error, r.progress, r.progress_message
    FROM rq r
    JOIN varde.task_body b ON b.created_at = r.created_at AND b.id = r.id
),
dl AS (
    SELECT d.task_id AS id,
           tp.name AS topic,
           d.identifier,
           'dead_letter' AS state,
           d.claims,
           d.failures,
           d.parent_id,
           d.root_id,
           d.created_at,
           d.dead_at AS completed_at,
           d.last_error,
           NULL::smallint AS progress,
           NULL::text AS progress_message
    FROM varde.topic tp
    CROSS JOIN LATERAL (
        SELECT dl.task_id, dl.identifier, dl.claims, dl.failures,
               dl.parent_id, dl.root_id, dl.created_at, dl.dead_at, dl.last_error
        FROM varde.dead_letter dl
        WHERE dl.topic_id = tp.id AND dl.identifier = ?
        ORDER BY dl.task_id DESC
        LIMIT ?
    ) d
    ORDER BY d.task_id DESC
    LIMIT ?
),
oc AS (
    SELECT o.task_id AS id,
           tp.name AS topic,
           o.identifier,
           CASE o.outcome
               WHEN 1 THEN 'succeeded'
               WHEN 2 THEN 'cancelled'
               WHEN 3 THEN 'expired'
               WHEN 4 THEN 'discarded'
               WHEN 5 THEN 'filtered'
               ELSE 'unknown'
           END AS state,
           o.claims,
           o.failures,
           NULL::bigint AS parent_id,
           NULL::bigint AS root_id,
           o.created_at,
           o.completed_at,
           o.last_error,
           NULL::smallint AS progress,
           NULL::text AS progress_message
    FROM varde.topic tp
    CROSS JOIN LATERAL (
        SELECT oc.task_id, oc.identifier, oc.outcome, oc.claims, oc.failures,
               oc.created_at, oc.completed_at, oc.last_error
        FROM varde.task_outcome oc
        WHERE oc.topic_id = tp.id AND oc.identifier = ?
        ORDER BY oc.task_id DESC
        LIMIT ?
    ) o
    ORDER BY o.task_id DESC
    LIMIT ?
)
SELECT * FROM (
    SELECT * FROM rq_full
    UNION ALL
    SELECT * FROM dl
    UNION ALL
    SELECT * FROM oc
) combined
ORDER BY id DESC
LIMIT ?
