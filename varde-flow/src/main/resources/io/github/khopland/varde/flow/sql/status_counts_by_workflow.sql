SELECT status, count(*) FROM varde.flow_run WHERE workflow_name = ? GROUP BY status
