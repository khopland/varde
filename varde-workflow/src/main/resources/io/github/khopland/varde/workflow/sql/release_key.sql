-- Takes a key from the run that holds it, if the run has finished and its window is over. Only a finished run has
-- expires_at. A condition on outcome could make Postgres read all finished runs when its statistics are old.
UPDATE varde.workflow_run
   SET holds_key = false
 WHERE workflow_name = :workflow::text AND business_key = :key::text AND holds_key AND expires_at IS NOT NULL
   AND key_window_ms IS NOT NULL
   AND updated_at + key_window_ms * interval '1 millisecond' <= :at::timestamptz
