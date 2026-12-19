UPDATE varde.workflow_run
   SET generation = generation + 1,
       input_content_type = ?,
       input_payload = ?,
       status = 0,
       failed_activations = 0,
       error_json = NULL,
       updated_at = ?
 WHERE id = ? AND activation = ?
