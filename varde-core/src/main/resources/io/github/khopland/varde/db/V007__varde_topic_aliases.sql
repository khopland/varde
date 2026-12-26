-- Topics that had other names. A name in aliases leads to the topic. first_name is the one it had first, which stays in the
-- idempotency keys of its tasks; null if it never had another. merged_into is the topic that takes over the tasks of this one.
ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS aliases text[] NOT NULL DEFAULT '{}';
ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS first_name text;
ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS merged_into int;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (7, 1, 'varde-core', 'Varde topic aliases')
ON CONFLICT (version) DO NOTHING;
