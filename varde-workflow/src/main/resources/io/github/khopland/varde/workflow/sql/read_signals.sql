SELECT signal_id AS id, name AS signal_name, dedup_key, content_type,
       COALESCE(octet_length(payload), 0) AS payload_bytes,
       created_at AS received_at, consumed_at, consumed_step_path
  FROM varde.workflow_event
 WHERE run_id = ? AND kind = 12
 ORDER BY signal_id ASC
 LIMIT ?
