INSERT INTO varde.topic (name, created_at)
VALUES (?, ?)
ON CONFLICT (name) DO NOTHING
