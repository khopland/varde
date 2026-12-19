SELECT id, signal_name, dedup_key, content_type,
       COALESCE(octet_length(payload), 0) AS payload_bytes,
       received_at, consumed_at, consumed_seq
  FROM varde.flow_signal
 WHERE run_id = ?
 ORDER BY id ASC
 LIMIT ?
