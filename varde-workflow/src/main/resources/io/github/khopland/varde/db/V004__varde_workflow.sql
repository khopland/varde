-- Varde schema V004 (varde-workflow): batch-capable durable workflow runs.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.
--
-- Every bytea payload column is written through Varde's PayloadCodecs, so a custom codec can transform or encrypt it.
-- error_json columns hold plain-text diagnostics only.

-- 1. Workflow runs (one row per workflow execution)
CREATE TABLE IF NOT EXISTS varde.workflow_run (
    id                  uuid PRIMARY KEY,
    workflow_name       text NOT NULL,
    business_key        text NOT NULL,
    uniqueness_mode     smallint NOT NULL DEFAULT 0, -- 0=FOREVER, 1=WHILE_OPEN, 2=FOR_DURATION
    unique_window_ms    bigint,                      -- FOR_DURATION window, applied when the run finishes
    unique_until        timestamptz,                 -- set for FOR_DURATION on completion
    status              smallint NOT NULL DEFAULT 0, -- 0=RUNNING, 1=WAITING, 2=COMPENSATING, 3=COMPLETED, 4=FAILED, 5=CANCELLED, 6=TERMINATED, 7=STUCK, 8=COMPENSATION_FAILED
    activation          bigint NOT NULL DEFAULT 0,   -- monotonic fencing token
    generation          integer NOT NULL DEFAULT 0,  -- incremented on RERUN_FROM_START / continueAsNew
    workflow_version    integer NOT NULL DEFAULT 1,
    parent_run_id       uuid REFERENCES varde.workflow_run (id) ON DELETE SET NULL, -- a parent may expire before its children
    parent_step_path    text,
    on_parent_cancel    smallint NOT NULL DEFAULT 0, -- 0=PROPAGATE, 1=ABANDON
    cancel_requested    boolean NOT NULL DEFAULT false,
    cancel_reason       text,
    failed_activations  integer NOT NULL DEFAULT 0,  -- consecutive failed activations since the last checkpoint write
    input_content_type  text NOT NULL,
    input_payload       bytea NOT NULL,
    output_content_type text,
    output_payload      bytea,
    error_json          jsonb,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,
    expires_at          timestamptz,                 -- retention deadline set when terminal
    CONSTRAINT workflow_run_status_chk CHECK (status BETWEEN 0 AND 8)
);

-- Uniqueness: only one FOREVER or currently-open run per (workflow_name, business_key)
CREATE UNIQUE INDEX IF NOT EXISTS workflow_run_open_key_uidx
    ON varde.workflow_run (workflow_name, business_key)
    WHERE status IN (0, 1, 2, 7, 8) OR uniqueness_mode = 0;

CREATE INDEX IF NOT EXISTS workflow_run_lookup_idx
    ON varde.workflow_run (workflow_name, business_key, created_at DESC);

CREATE INDEX IF NOT EXISTS workflow_run_status_updated_idx
    ON varde.workflow_run (workflow_name, status, updated_at DESC);

-- The admin API and dashboard list the newest runs of all workflows, with and without a status filter
CREATE INDEX IF NOT EXISTS workflow_run_updated_idx
    ON varde.workflow_run (updated_at DESC);

CREATE INDEX IF NOT EXISTS workflow_run_any_status_updated_idx
    ON varde.workflow_run (status, updated_at DESC);

CREATE INDEX IF NOT EXISTS workflow_run_parent_idx
    ON varde.workflow_run (parent_run_id)
    WHERE parent_run_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS workflow_run_expires_idx
    ON varde.workflow_run (expires_at)
    WHERE expires_at IS NOT NULL;

-- 2. Named step checkpoints per run generation
CREATE TABLE IF NOT EXISTS varde.workflow_event (
    run_id              uuid NOT NULL REFERENCES varde.workflow_run (id) ON DELETE CASCADE,
    generation          integer NOT NULL DEFAULT 0,
    step_path           text NOT NULL,               -- e.g. 'charge', 'checks/0/reserve', 'items[0]/ship'
    ordinal             integer NOT NULL,            -- monotonic completion order within (run_id, generation)
    kind                smallint NOT NULL,           -- 0=STEP, 1=TRANSACT, 2=TIMER, 3=SIGNAL, 4=BRANCH, 5=CHILD_START, 6=CHILD_DONE, 7=PARALLEL, 8=COMPENSATION, 9=WAIT_ANY, 10=PUSH, 11=STATE
    name                text NOT NULL,
    status              smallint NOT NULL DEFAULT 0, -- 0=OK, 1=FAILED, 2=SKIPPED, 3=TIMED_OUT
    attempt             integer NOT NULL DEFAULT 1,
    value_type          text,
    content_type        text,
    payload             bytea,
    slots_json          jsonb,
    error_json          jsonb,
    duration_ms         integer,
    created_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, generation, step_path)
);

CREATE INDEX IF NOT EXISTS workflow_event_ordinal_idx
    ON varde.workflow_event (run_id, generation, ordinal ASC);

-- 3. Durable FIFO signal inbox per run
CREATE TABLE IF NOT EXISTS varde.workflow_signal (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              uuid NOT NULL REFERENCES varde.workflow_run (id) ON DELETE CASCADE,
    signal_name         text NOT NULL,
    dedup_key           text,
    content_type        text NOT NULL,
    payload             bytea NOT NULL,
    received_at         timestamptz NOT NULL DEFAULT now(),
    consumed_at         timestamptz,
    consumed_generation integer,
    consumed_step_path  text
);

CREATE UNIQUE INDEX IF NOT EXISTS workflow_signal_dedup_uidx
    ON varde.workflow_signal (run_id, signal_name, dedup_key)
    WHERE dedup_key IS NOT NULL;

-- Also serves the ON DELETE CASCADE of expired runs
CREATE INDEX IF NOT EXISTS workflow_signal_run_idx
    ON varde.workflow_signal (run_id, id);

CREATE INDEX IF NOT EXISTS workflow_signal_pending_idx
    ON varde.workflow_signal (run_id, signal_name, id ASC)
    WHERE consumed_at IS NULL;

-- 4. Live queryable run state
CREATE TABLE IF NOT EXISTS varde.workflow_state (
    run_id              uuid NOT NULL REFERENCES varde.workflow_run (id) ON DELETE CASCADE,
    state_key           text NOT NULL,
    content_type        text NOT NULL,
    payload             bytea NOT NULL,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, state_key)
);

INSERT INTO varde.schema_version (version, description)
VALUES (4, 'varde-workflow tables')
ON CONFLICT (version) DO NOTHING;
