-- Varde schema V003
--
-- Outcome 5 = FILTERED: Decision.filtered(reason) finished the task without doing its work.
-- The reason is kept in last_error. Re-adding the CHECK validates existing rows once; every
-- existing value already satisfies the wider constraint.
ALTER TABLE varde.task_outcome DROP CONSTRAINT IF EXISTS task_outcome_chk;

ALTER TABLE varde.task_outcome
    ADD CONSTRAINT task_outcome_chk CHECK (outcome IN (1, 2, 3, 4, 5));

INSERT INTO varde.schema_version (version, description)
VALUES (3, 'FILTERED task outcome')
ON CONFLICT (version) DO NOTHING;
