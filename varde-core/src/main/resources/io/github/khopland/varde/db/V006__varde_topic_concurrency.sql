-- How many tasks of a topic run at once, as set while nodes run: {"per_node", "cluster", "updated_at", "updated_by"}.
-- Null leaves it to the code of each node.
ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS concurrency jsonb;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (6, 1, 'varde-core', 'Varde topic concurrency')
ON CONFLICT (version) DO NOTHING;
