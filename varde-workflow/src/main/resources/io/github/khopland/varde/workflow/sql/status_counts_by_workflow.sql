SELECT status, count(*) FROM varde.workflow_run WHERE workflow_name = ? GROUP BY status
