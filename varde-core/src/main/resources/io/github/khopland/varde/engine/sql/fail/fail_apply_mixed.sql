, cancel_in AS (
    SELECT u.id, u.err
    FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
),
del_cancel AS (
    DELETE FROM varde.run_queue q
    USING cancel_in c
    WHERE q.task_id = c.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err, q.batch_id
),
ins_cancel AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
    )
    SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err
    FROM del_cancel d
),
dead_in AS (
    SELECT u.id, u.new_failures, u.err
    FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, new_failures, err)
),
del_dead AS (
    DELETE FROM varde.run_queue q
    USING dead_in d
    WHERE q.task_id = d.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, d.new_failures, d.err, q.batch_id
),
ins_dead AS (
    INSERT INTO varde.dead_letter (
        task_id, topic_id, identifier, claims, failures,
        created_at, dead_at, content_type, payload, headers, system_meta, last_error,
        parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.topic_id, d.identifier, d.claims, d.new_failures,
           d.created_at, ?, b.content_type, b.payload, b.headers, b.system_meta, d.err,
           b.parent_id, b.root_id, d.batch_id
    FROM del_dead d
    JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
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
