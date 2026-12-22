-- For selector.sql: conditions on a queued task
(:state::smallint IS NULL OR CASE WHEN q.node_id IS NOT NULL THEN 1 ELSE q.stage END = :state::smallint)
  AND (:error::text IS NULL OR strpos(q.suspend_reason, :error::text) > 0)
