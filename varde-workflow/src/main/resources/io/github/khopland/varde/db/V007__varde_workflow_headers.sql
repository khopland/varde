-- The headers that a run was started with, a JSON object of strings. Null if it has none.
ALTER TABLE varde.workflow_run ADD COLUMN IF NOT EXISTS headers jsonb;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (7, 4, 'varde-workflow', 'varde-workflow headers')
ON CONFLICT (version) DO NOTHING;
