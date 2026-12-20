UPDATE varde.workflow_run
   SET updated_at = ?,
       failed_activations = 0,
       state_json = COALESCE(state_json, '{}'::jsonb) || jsonb_build_object(
           ?::text,
           jsonb_build_object(
               'content_type', ?::text,
               'payload_b64', encode(?::bytea, 'base64'),
               'updated_at', to_char(?::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
           )
       )
 WHERE id = ? AND activation = ?
RETURNING id
