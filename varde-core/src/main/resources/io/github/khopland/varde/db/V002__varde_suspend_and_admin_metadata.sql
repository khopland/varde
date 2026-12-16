-- Varde schema migration V002: suspended tasks, topic pause metadata, and rate-limit audit/revision.

ALTER TABLE varde.topic
    ADD COLUMN IF NOT EXISTS paused_reason text,
    ADD COLUMN IF NOT EXISTS paused_by text;

ALTER TABLE varde.topic_rate_limit
    ADD COLUMN IF NOT EXISTS updated_by text,
    ADD COLUMN IF NOT EXISTS revision bigint NOT NULL DEFAULT 1;

ALTER TABLE varde.run_queue
    ADD COLUMN IF NOT EXISTS suspend_reason text;

ALTER TABLE varde.run_queue
    DROP CONSTRAINT IF EXISTS run_queue_state_chk;

ALTER TABLE varde.run_queue
    ADD CONSTRAINT run_queue_state_chk CHECK (state IN (0, 1, 2, 3));

CREATE INDEX IF NOT EXISTS run_queue_suspended_idx
    ON varde.run_queue (topic_id, task_id ASC)
    WHERE state = 3;

CREATE OR REPLACE VIEW varde.task_view AS
SELECT tp.name AS topic,
       q.task_id AS id,
       q.identifier,
       CASE q.state
           WHEN 0 THEN 'ready'
           WHEN 1 THEN 'active'
           WHEN 2 THEN 'scheduled'
           WHEN 3 THEN 'suspended'
           ELSE 'unknown'
       END AS state,
       q.claims,
       q.failures,
       q.priority,
       q.run_at,
       q.expires_at,
       n.name AS node,
       q.parent_id,
       q.root_id,
       q.created_at,
       NULL::timestamptz AS completed_at,
       q.content_type,
       COALESCE(q.headers, '{}'::jsonb) AS headers,
       CASE WHEN q.state = 3 THEN q.suspend_reason END AS last_error,
       q.cancel_requested_at
FROM varde.run_queue q
JOIN varde.topic tp ON tp.id = q.topic_id
LEFT JOIN varde.node n ON n.id = q.node_id
UNION ALL
SELECT tp.name AS topic,
       d.task_id AS id,
       d.identifier,
       'dead_letter' AS state,
       d.claims,
       d.failures,
       NULL::smallint AS priority,
       NULL::timestamptz AS run_at,
       NULL::timestamptz AS expires_at,
       NULL::text AS node,
       d.parent_id,
       d.root_id,
       d.created_at,
       d.dead_at AS completed_at,
       d.content_type,
       COALESCE(d.headers, '{}'::jsonb) AS headers,
       d.last_error,
       NULL::timestamptz AS cancel_requested_at
FROM varde.dead_letter d
JOIN varde.topic tp ON tp.id = d.topic_id
UNION ALL
SELECT tp.name AS topic,
       o.task_id AS id,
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
       NULL::smallint AS priority,
       NULL::timestamptz AS run_at,
       NULL::timestamptz AS expires_at,
       NULL::text AS node,
       o.parent_id,
       o.root_id,
       o.created_at,
       o.completed_at,
       o.content_type,
       COALESCE(o.headers, '{}'::jsonb) AS headers,
       o.last_error,
       NULL::timestamptz AS cancel_requested_at
FROM varde.task_outcome o
JOIN varde.topic tp ON tp.id = o.topic_id;

INSERT INTO varde.schema_version (version, description)
VALUES (2, 'Suspended tasks, pause metadata, header indexes, and rate limit revisions')
ON CONFLICT (version) DO NOTHING;
