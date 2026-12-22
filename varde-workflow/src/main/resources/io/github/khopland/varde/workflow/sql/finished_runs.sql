-- Which of these runs have finished: only those have expires_at, see release_key.sql
SELECT id FROM varde.workflow_run WHERE id = ANY(:ids::uuid[]) AND expires_at IS NOT NULL
