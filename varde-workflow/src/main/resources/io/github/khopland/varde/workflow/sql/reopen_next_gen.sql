UPDATE varde.workflow_run
   SET status = 0, generation = generation + 1, failed_activations = 0,
       cancel_requested = false, cancel_reason = NULL,
       error_json = NULL, output_content_type = NULL, output_payload = NULL,
       finished_at = NULL, expires_at = NULL, unique_until = NULL, updated_at = ?
 WHERE id = ? AND status IN (4, 5, 6, 7)
