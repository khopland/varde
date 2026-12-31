-- Lets housekeeping find cancelled batches with waiting tasks without scanning completed batches.
-- Leaves pending_count out of the index so counter updates stay in-place (HOT).
CREATE INDEX IF NOT EXISTS task_batch_cancelled_idx
    ON varde.task_batch (batch_id) WHERE state = 3;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (6, 1, 'varde-core', 'Index cancelled batches for housekeeping recovery')
ON CONFLICT (version) DO NOTHING;
