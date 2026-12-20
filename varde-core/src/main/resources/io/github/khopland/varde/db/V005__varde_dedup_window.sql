-- Varde schema V005: time-windowed deduplication (TaskDraft.Builder.dedupKey(key, window)).
-- Only pushes that ask for a window write here: plain pushes and dedupKey(key) pushes never touch this table.

-- One row per (topic, key) whose window has been claimed. A push claims the key when no row exists or the row's
-- window has ended, and inserts its task only then; other pushes of the key are deduplicated. task_id is the task
-- that claimed the window, returned to the pushes it deduplicates.
CREATE TABLE IF NOT EXISTS varde.dedup_window (
    topic_id    int NOT NULL,
    dedup_key   text NOT NULL,
    expires_at  timestamptz NOT NULL,
    task_id     bigint NOT NULL,
    PRIMARY KEY (topic_id, dedup_key)
);

-- Housekeeping deletes ended windows in batches, oldest first
CREATE INDEX IF NOT EXISTS dedup_window_expires_idx
    ON varde.dedup_window (expires_at);

INSERT INTO varde.schema_version (version, description)
VALUES (5, 'Time-windowed deduplication')
ON CONFLICT (version) DO NOTHING;
