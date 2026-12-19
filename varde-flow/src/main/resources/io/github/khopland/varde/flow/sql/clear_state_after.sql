WITH truncated AS (
    SELECT branch_path, seq, name FROM varde.flow_event WHERE kind = 13 AND {{events_after}}
)
DELETE FROM varde.flow_state s
 WHERE s.run_id = ?
   AND s.state_key IN (SELECT name FROM truncated)
   AND NOT EXISTS (
        SELECT 1 FROM varde.flow_event kept
         WHERE kept.run_id = s.run_id AND kept.generation = ? AND kept.kind = 13 AND kept.name = s.state_key
           AND NOT EXISTS (SELECT 1 FROM truncated t
                            WHERE t.branch_path = kept.branch_path AND t.seq = kept.seq)
   )
