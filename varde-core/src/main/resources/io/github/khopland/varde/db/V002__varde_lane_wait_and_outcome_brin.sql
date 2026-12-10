-- Varde schema V002
--
-- 1) SINGULAR lane-wait index. A task that was claimed and is now waiting to run again
--    (retry backoff, uncounted retry, or Decision.later) still holds its key's place in line,
--    so _claim must find it whatever block_lane_on_dead_letter says. Every such row has
--    claims > 0 (failures > 0 implies claims > 0), so the predicate is claims > 0 rather
--    than V001's failures > 0, which missed uncounted retries and Decision.later.
DROP INDEX IF EXISTS varde.run_queue_retrying_ident_idx;

CREATE INDEX IF NOT EXISTS run_queue_lane_wait_idx
    ON varde.run_queue (topic_id, identifier, task_id)
    WHERE state = 2 AND claims > 0;

-- 2) BRIN on task_outcome.created_at. find_expired_partitions uses it to keep a task_body
--    partition while a retained outcome still points into it (a task created long before it
--    finished), so replay works for the whole retention window. created_at tracks
--    completed_at closely for almost every row, which is what BRIN needs, and it costs
--    next to nothing on insert.
CREATE INDEX IF NOT EXISTS task_outcome_created_brin
    ON varde.task_outcome USING brin (created_at);

INSERT INTO varde.schema_version (version, description)
VALUES (2, 'SINGULAR lane-wait index and task_outcome created_at BRIN')
ON CONFLICT (version) DO NOTHING;
