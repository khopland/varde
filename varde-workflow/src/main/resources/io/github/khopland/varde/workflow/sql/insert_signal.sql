WITH next_id AS (SELECT nextval('varde.workflow_event_signal_id_seq') AS id)
INSERT INTO varde.workflow_event (
    run_id, generation, step_path, ordinal, kind, name, status, attempt,
    signal_id, dedup_key, content_type, payload, created_at
)
SELECT ?, -1, 'signal:' || next_id.id::text, 0, 12, ?, 0, 1,
       next_id.id, ?, ?, ?, ?
  FROM next_id
ON CONFLICT (run_id, name, dedup_key) WHERE kind = 12 AND dedup_key IS NOT NULL DO NOTHING
