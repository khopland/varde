, cancel_in AS (
    SELECT u.id, u.err
    FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
),
del_cancel AS (
    DELETE FROM varde.run_queue q
    USING cancel_in c
    WHERE q.task_id = c.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
ins_cancel AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id
    FROM del_cancel d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
dead_in AS (
    SELECT u.id, u.new_failures, u.err
    FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, new_failures, err)
),
del_dead AS (
    DELETE FROM varde.run_queue q
    USING dead_in d
    WHERE q.task_id = d.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, d.new_failures, d.err, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
ins_dead AS (
    INSERT INTO varde.dead_letter (
        task_id, topic_id, identifier, claims, failures,
        created_at, dead_at, content_type, payload, headers, system_meta, last_error,
        parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.topic_id, d.identifier, d.claims, d.new_failures,
           d.created_at, ?, d.content_type, d.payload, d.headers, d.system_meta, d.err,
           d.parent_id, d.root_id, d.batch_id
    FROM del_dead d
),
%s
UPDATE varde.run_queue q
SET state               = r.next_state,
    node_id             = NULL,
    failures            = r.new_failures,
    first_failed_at     = r.first_failed_at,
    run_at              = r.next_run,
    cancel_requested_at = NULL,
    progress            = NULL,
    progress_message    = NULL,
    progress_at         = NULL
FROM unnest(?::bigint[], ?::int2[], ?::int4[], ?::timestamptz[], ?::timestamptz[])
     AS r(id, next_state, new_failures, first_failed_at, next_run)
WHERE q.task_id = r.id
