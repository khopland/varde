-- Normalized error signature for grouping dead letters by root cause and top application frame.
ALTER TABLE varde.task_outcome ADD COLUMN IF NOT EXISTS error_signature text;

CREATE INDEX IF NOT EXISTS task_outcome_dead_sig_idx
    ON varde.task_outcome (topic_id, error_signature, task_id)
    WHERE outcome = 6;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (8, 1, 'varde-core', 'Dead-letter error signature and grouping index')
ON CONFLICT (version) DO NOTHING;
