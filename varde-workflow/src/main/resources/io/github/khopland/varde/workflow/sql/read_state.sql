SELECT entry->>'content_type' AS content_type,
       decode(entry->>'payload_b64', 'base64') AS payload
  FROM varde.workflow_run r,
       LATERAL (SELECT r.state_json -> ?::text AS entry) s
 WHERE r.id = ? AND s.entry IS NOT NULL
