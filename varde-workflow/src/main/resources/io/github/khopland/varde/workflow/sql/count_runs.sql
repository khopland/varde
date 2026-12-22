SELECT workflow_name, status, count(*) FROM varde.workflow_run WHERE outcome IS NULL AND {{filter}} GROUP BY 1, 2
UNION ALL
SELECT workflow_name, outcome, count(*) FROM varde.workflow_run WHERE outcome IS NOT NULL AND {{filter}} GROUP BY 1, 2
