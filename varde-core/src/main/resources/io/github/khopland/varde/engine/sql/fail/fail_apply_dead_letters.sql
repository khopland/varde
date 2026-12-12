, dead_in AS (
    SELECT u.id, u.new_failures, u.err
    FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, new_failures, err)
),
del_dead AS (
    DELETE FROM varde.run_queue q
    USING dead_in d
    WHERE q.task_id = d.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, d.new_failures, d.err, q.batch_id
),
%s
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
