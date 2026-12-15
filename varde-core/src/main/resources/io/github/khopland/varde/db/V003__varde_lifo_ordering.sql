-- ============================================================================
-- Varde LIFO topic ordering (V003)
-- ============================================================================
-- Allows ordering = 2 (LIFO: priority DESC, task_id DESC) on varde.topic and
-- adds a matching partial ready index for O(limit) newest-first claims.
-- ============================================================================

ALTER TABLE varde.topic DROP CONSTRAINT IF EXISTS topic_ordering_chk;
ALTER TABLE varde.topic ADD CONSTRAINT topic_ordering_chk CHECK (ordering IN (0, 1, 2));

CREATE INDEX IF NOT EXISTS run_queue_lifo_ready_idx
    ON varde.run_queue (topic_id, priority DESC, task_id DESC)
    WHERE state = 0 AND lane_shard IS NULL;

INSERT INTO varde.schema_version (version, description)
VALUES (3, 'LIFO topic ordering')
ON CONFLICT (version) DO NOTHING;
