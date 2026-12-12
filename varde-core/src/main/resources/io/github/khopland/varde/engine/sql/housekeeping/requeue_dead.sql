WITH clk AS MATERIALIZED (
    SELECT (now() + (?::bigint * interval '1 microsecond'))             AS tx_now,
           (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS clock_now
),
requeued AS (
    UPDATE varde.run_queue q
    SET state            = 0,
        node_id          = NULL,
        lease_requeues   = q.lease_requeues + 1,
        progress         = NULL,
        progress_message = NULL,
        progress_at      = NULL
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.state   = 1
    RETURNING q.task_id, q.topic_id
),
crashed AS (
    DELETE FROM varde.run_queue q
    USING unnest(?::bigint[], ?::int4[]) AS u(id, claims)
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.state   = 1
    RETURNING q.*
),
crashed_dl AS (
    INSERT INTO varde.dead_letter (
        task_id, topic_id, identifier, claims, failures,
        created_at, dead_at, content_type, payload, headers, system_meta, last_error,
        parent_id, root_id, batch_id
    )
    SELECT
        d.task_id, d.topic_id, d.identifier, d.claims, d.failures,
        d.created_at, (SELECT c.tx_now FROM clk c), b.content_type, b.payload, b.headers, b.system_meta,
        'Exceeded maximum claim limit (suspected crash loop)',
        b.parent_id, b.root_id, d.batch_id
    FROM crashed d
    JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
    RETURNING topic_id
),
%s,
stopped AS (
    UPDATE varde.node n
    SET stopped_at = c.clock_now
    FROM clk c
    WHERE n.stopped_at IS NULL
      AND n.expires_at <= c.clock_now
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue q
          WHERE q.node_id = n.id
            AND q.state = 1
            AND q.task_id <> ALL (ARRAY(
                SELECT r.task_id FROM requeued r
                UNION ALL
                SELECT x.task_id FROM crashed x
            ))
      )
)
SELECT
    (SELECT count(*) FROM requeued)::int AS requeued,
    ARRAY(
        SELECT r.topic_id FROM requeued r
        UNION SELECT d.topic_id FROM crashed_dl d
    )                                    AS woken
