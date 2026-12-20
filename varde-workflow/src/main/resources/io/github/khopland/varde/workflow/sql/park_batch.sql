WITH params AS (
    SELECT ?::timestamptz AS now_ts
),
inp AS MATERIALIZED (
    SELECT b.run_id, b.activation
      FROM unnest(?::uuid[], ?::bigint[]) AS b(run_id, activation)
),
locked AS MATERIALIZED (
    SELECT r.id, b.activation
      FROM varde.workflow_run r
      JOIN inp b ON b.run_id = r.id
     WHERE r.activation = b.activation
     ORDER BY r.id ASC
       FOR UPDATE OF r
)
UPDATE varde.workflow_run r
   SET status = 1, updated_at = p.now_ts
  FROM locked l, params p
 WHERE r.id = l.id AND r.activation = l.activation
RETURNING r.id
