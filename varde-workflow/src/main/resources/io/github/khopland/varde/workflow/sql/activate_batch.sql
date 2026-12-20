WITH params AS (
    SELECT ?::timestamptz AS now_ts, ?::uuid[] AS ids, ?::text AS wf_name
),
locked AS MATERIALIZED (
    SELECT r.id
      FROM varde.workflow_run r, params p
     WHERE r.id = ANY(p.ids) AND r.workflow_name = p.wf_name AND r.status IN (0, 1, 2, 7)
     ORDER BY r.id ASC
       FOR UPDATE OF r
)
UPDATE varde.workflow_run r
   SET activation = r.activation + 1,
       status = CASE WHEN r.status = 2 THEN 2 ELSE 0 END,
       updated_at = p.now_ts
  FROM locked l, params p
 WHERE r.id = l.id
RETURNING r.id, r.activation, r.generation, r.status, r.workflow_version, r.business_key, r.cancel_requested, r.cancel_reason,
          r.input_content_type, r.input_payload,
          r.error_json->>'type' AS error_type, r.error_json->>'message' AS error_message,
          r.error_json->>'stackTrace' AS error_stack
