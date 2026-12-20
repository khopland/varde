SELECT signal_id AS id, name AS signal_name, content_type, payload
  FROM varde.workflow_event
 WHERE run_id = ? AND kind = 12 AND consumed_at IS NULL AND name = ANY (?) AND signal_id > ?
 ORDER BY signal_id
 LIMIT ?
