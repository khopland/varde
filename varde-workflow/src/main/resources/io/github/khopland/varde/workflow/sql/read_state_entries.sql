SELECT e.key AS state_key,
       e.value->>'content_type' AS content_type,
       COALESCE(octet_length(decode(e.value->>'payload_b64', 'base64')), 0) AS payload_bytes,
       (e.value->>'updated_at')::timestamptz AS updated_at
  FROM varde.workflow_run r,
       LATERAL jsonb_each(COALESCE(r.state_json, '{}'::jsonb)) AS e(key, value)
 WHERE r.id = ?
 ORDER BY e.key ASC
 LIMIT ?
