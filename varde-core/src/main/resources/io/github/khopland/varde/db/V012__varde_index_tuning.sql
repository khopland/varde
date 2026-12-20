-- Varde schema V012: partial-index tuning for Ordering.FAIR, covering indexes for housekeeping wake-up,
-- and autovacuum tuning for dedup_window.

-- Leave FAIR tasks out of SINGULAR's active, lane-wait, and suspended partial indexes (matching V007's
-- run_queue_shard_ready_idx), so FAIR tasks pay no duplicate index writes or WAL.
DROP INDEX IF EXISTS varde.run_queue_lane_wait_idx;
CREATE INDEX IF NOT EXISTS run_queue_lane_wait_idx
    ON varde.run_queue (topic_id, identifier, priority DESC, task_id ASC)
    WHERE state = 2 AND claims > 0 AND lane_shard IS NOT NULL AND fairness_key IS NULL;

DROP INDEX IF EXISTS varde.run_queue_active_ident_idx;
CREATE INDEX IF NOT EXISTS run_queue_active_ident_idx
    ON varde.run_queue (topic_id, lane_shard, identifier)
    WHERE state = 1 AND lane_shard IS NOT NULL AND fairness_key IS NULL;

DROP INDEX IF EXISTS varde.run_queue_suspended_ident_idx;
CREATE INDEX IF NOT EXISTS run_queue_suspended_ident_idx
    ON varde.run_queue (topic_id, lane_shard, identifier)
    WHERE state = 3 AND lane_shard IS NOT NULL AND fairness_key IS NULL;

-- Include task_id so housekeeping's next_wake_at exclusion stays an index-only scan.
DROP INDEX IF EXISTS varde.run_queue_sched_idx;
CREATE INDEX IF NOT EXISTS run_queue_sched_idx
    ON varde.run_queue (run_at)
    INCLUDE (task_id)
    WHERE state = 2;

DROP INDEX IF EXISTS varde.run_queue_ttl_idx;
CREATE INDEX IF NOT EXISTS run_queue_ttl_idx
    ON varde.run_queue (expires_at)
    INCLUDE (task_id)
    WHERE state IN (0, 2) AND expires_at IS NOT NULL;

-- dedup_window churns continuously under windowed dedup traffic; vacuum aggressively like run_queue.
ALTER TABLE varde.dedup_window SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_cost_delay = 2
);

INSERT INTO varde.schema_version (version, description)
VALUES (12, 'Index and autovacuum tuning')
ON CONFLICT (version) DO NOTHING;
