-- For selector.sql: conditions on a dead letter or another finished task
q.outcome = ANY (:outcomes::smallint[])
  AND (:finished_from::timestamptz IS NULL OR q.completed_at >= :finished_from::timestamptz)
  AND (:finished_to::timestamptz IS NULL OR q.completed_at < :finished_to::timestamptz)
  AND (:error::text IS NULL OR strpos(q.last_error, :error::text) > 0)
  AND (:error_signature::text IS NULL
       OR q.error_signature = :error_signature::text
       OR (q.error_signature IS NULL AND COALESCE(split_part(q.last_error, ':', 1), 'unknown') = :error_signature::text))
