-- Varde Flow schema V001: durable workflow runs.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.
--
-- Every bytea payload column is written through Varde's PayloadCodecs, so an encrypting codec (for example
-- VardeCrypto.sealingCodecs) protects it. error_json columns hold plain-text diagnostics only.

-- 1. Workflow runs (one row per workflow execution)
CREATE TABLE IF NOT EXISTS varde.flow_run (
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
    parent_run_id       uuid REFERENCES varde.flow_run (id) ON DELETE SET NULL, -- a parent may expire before its children
    parent_branch_path  text,
    parent_seq          integer,
    on_parent_cancel    smallint NOT NULL DEFAULT 0, -- 0=PROPAGATE, 1=ABANDON
    cancel_requested    boolean NOT NULL DEFAULT false,
    cancel_reason       text,
    failed_activations  integer NOT NULL DEFAULT 0,  -- consecutive failed activations since the last journal write
    input_content_type  text NOT NULL,
    input_payload       bytea NOT NULL,
    output_content_type text,
    output_payload      bytea,
    error_json          jsonb,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,
    expires_at          timestamptz,                 -- retention deadline set when terminal
    CONSTRAINT flow_run_status_chk CHECK (status BETWEEN 0 AND 8)
);

-- Uniqueness: only one FOREVER or currently-open run per (workflow_name, business_key)
CREATE UNIQUE INDEX IF NOT EXISTS flow_run_open_key_uidx
    ON varde.flow_run (workflow_name, business_key)
    WHERE status IN (0, 1, 2, 7, 8) OR uniqueness_mode = 0;

CREATE INDEX IF NOT EXISTS flow_run_lookup_idx
    ON varde.flow_run (workflow_name, business_key, created_at DESC);

CREATE INDEX IF NOT EXISTS flow_run_status_updated_idx
    ON varde.flow_run (workflow_name, status, updated_at DESC);

-- The admin API and dashboard list the newest runs of all workflows, with and without a status filter
CREATE INDEX IF NOT EXISTS flow_run_updated_idx
    ON varde.flow_run (updated_at DESC);

CREATE INDEX IF NOT EXISTS flow_run_any_status_updated_idx
    ON varde.flow_run (status, updated_at DESC);

CREATE INDEX IF NOT EXISTS flow_run_parent_idx
    ON varde.flow_run (parent_run_id)
    WHERE parent_run_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS flow_run_expires_idx
    ON varde.flow_run (expires_at)
    WHERE expires_at IS NOT NULL;

-- 2. Append-only deterministic replay journal
CREATE TABLE IF NOT EXISTS varde.flow_event (
    run_id              uuid NOT NULL REFERENCES varde.flow_run (id) ON DELETE CASCADE,
    generation          integer NOT NULL DEFAULT 0,
    branch_path         text NOT NULL DEFAULT '',    -- '' for root; '3/0', '3/1' for parallel branches of seq 3
    seq                 integer NOT NULL,
    kind                smallint NOT NULL,           -- 0=STEP, 1=TRANSACT, 2=TIMER, 3=SIGNAL, 4=NOW, 5=UUID, 6=RANDOM, 7=CHILD_START, 8=CHILD_DONE, 9=PARALLEL, 10=VERSION, 11=COMPENSATION, 12=WAIT_ANY, 13=STATE
    name                text NOT NULL,
    status              smallint NOT NULL DEFAULT 0, -- 0=OK, 1=FAILED, 2=SKIPPED, 3=TIMED_OUT
    attempt             integer NOT NULL DEFAULT 1,
    value_type          text,                        -- runtime class name captured on write (or alias) for type-inferred replay
    content_type        text,
    payload             bytea,
    error_json          jsonb,
    duration_ms         integer,
    created_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, generation, branch_path, seq)
);

-- 3. Durable FIFO signal inbox per run
CREATE TABLE IF NOT EXISTS varde.flow_signal (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              uuid NOT NULL REFERENCES varde.flow_run (id) ON DELETE CASCADE,
    signal_name         text NOT NULL,
    dedup_key           text,
    content_type        text NOT NULL,
    payload             bytea NOT NULL,
    received_at         timestamptz NOT NULL DEFAULT now(),
    consumed_at         timestamptz,
    -- The journal entry that recorded it (generation, branch_path, seq)
    consumed_generation integer,
    consumed_branch_path text,
    consumed_seq        integer
);

CREATE UNIQUE INDEX IF NOT EXISTS flow_signal_dedup_uidx
    ON varde.flow_signal (run_id, signal_name, dedup_key)
    WHERE dedup_key IS NOT NULL;

-- Also serves the ON DELETE CASCADE of expired runs
CREATE INDEX IF NOT EXISTS flow_signal_run_idx
    ON varde.flow_signal (run_id, id);

CREATE INDEX IF NOT EXISTS flow_signal_pending_idx
    ON varde.flow_signal (run_id, signal_name, id ASC)
    WHERE consumed_at IS NULL;

-- 4. Live queryable run state
CREATE TABLE IF NOT EXISTS varde.flow_state (
    run_id              uuid NOT NULL REFERENCES varde.flow_run (id) ON DELETE CASCADE,
    state_key           text NOT NULL,
    content_type        text NOT NULL,
    payload             bytea NOT NULL,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, state_key)
);
