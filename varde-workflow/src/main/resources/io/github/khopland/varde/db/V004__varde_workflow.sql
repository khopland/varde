-- Varde's workflow table. Pure DDL: no functions, no triggers. docs/architecture.md explains the design.

-- One row per run. The columns that change while a run is open come after the ones that do not, and no index holds any of
-- them: an update then writes no index and logs only the bytes that differ.
CREATE TABLE IF NOT EXISTS varde.workflow_run (
    id                uuid PRIMARY KEY,   -- version 7: its first 48 bits are the time the run was created
    workflow_name     text NOT NULL,
    business_key      text NOT NULL,
    key_window_ms     bigint,             -- how long a finished run keeps its key: 0 not at all, NULL forever
    parent_run_id     uuid,
    parent_workflow   text,
    cancel_with_parent boolean NOT NULL DEFAULT false,
    version           int NOT NULL,
    starts_at         timestamptz,        -- a delayed start
    holds_key         boolean NOT NULL DEFAULT true,
    outcome           smallint,           -- the status of a finished run
    expires_at        timestamptz,        -- when a finished run is deleted
    input_type        text NOT NULL,
    input             bytea NOT NULL,
    output_type       text,
    output            bytea,
    -- What the run has done and received, in the format of Journal.java. When the entries in the column journal take too much
    -- room, they move on to the first part that is free.
    part1             bytea,
    part2             bytea,
    part3             bytea,
    part4             bytea,
    part5             bytea,
    part6             bytea,
    revision          bigint NOT NULL DEFAULT 0, -- counts the updates; each one names the revision it replaces
    generation        int NOT NULL DEFAULT 0,
    -- 0=RUNNING, 1=WAITING, 2=COMPENSATING, 3=COMPLETED, 4=FAILED, 5=CANCELLED, 6=TERMINATED, 7=STUCK, 8=COMPENSATION_FAILED
    status            smallint NOT NULL DEFAULT 0,
    failures          int NOT NULL DEFAULT 0,    -- failed activations since the last recorded step
    updated_at        timestamptz NOT NULL,
    cancel_requested  boolean NOT NULL DEFAULT false,
    cancel_reason     text,
    error             jsonb,
    journal           bytea NOT NULL DEFAULT ''  -- the newest entries
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.05);

-- The journal changes with every step, so it has to stay in the row.
ALTER TABLE varde.workflow_run ALTER COLUMN journal SET STORAGE PLAIN;

CREATE UNIQUE INDEX IF NOT EXISTS workflow_run_key_idx ON varde.workflow_run (workflow_name, business_key) WHERE holds_key;
CREATE INDEX IF NOT EXISTS workflow_run_open_idx ON varde.workflow_run (workflow_name, id) WHERE outcome IS NULL;
CREATE INDEX IF NOT EXISTS workflow_run_finished_idx ON varde.workflow_run (outcome, expires_at) INCLUDE (workflow_name)
    WHERE outcome IS NOT NULL;
CREATE INDEX IF NOT EXISTS workflow_run_parent_idx ON varde.workflow_run (parent_run_id) WHERE parent_run_id IS NOT NULL;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (4, 4, 'varde-workflow', 'varde-workflow tables')
ON CONFLICT (version) DO NOTHING;
