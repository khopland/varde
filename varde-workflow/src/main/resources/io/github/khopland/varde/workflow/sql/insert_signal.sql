INSERT INTO varde.workflow_signal (run_id, signal_name, dedup_key, content_type, payload, received_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (run_id, signal_name, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
