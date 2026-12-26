-- Varde schema V009 (varde-resilience): cluster-wide backoff signals (CoordinatedBackoff)
-- and canary auto-revive leases (CanaryAutoRevive).
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

CREATE TABLE IF NOT EXISTS varde.claim_backoff (
    scope_key    text PRIMARY KEY,
    paused_until timestamptz NOT NULL,
    reason       text,
    reported_by  bigint NOT NULL,
    updated_at   timestamptz NOT NULL
) WITH (fillfactor = 50);

CREATE TABLE IF NOT EXISTS varde.canary_revive (
    topic                text PRIMARY KEY,
    state                smallint NOT NULL DEFAULT 0, -- 0=IDLE, 1=PROBING, 2=RAMPING, 3=COOLDOWN
    canary_task_id       bigint,
    owner_node_id        bigint,
    lease_until          timestamptz,
    cooldown_until       timestamptz,
    consecutive_failures int NOT NULL DEFAULT 0,
    current_rate         double precision,
    updated_at           timestamptz NOT NULL
) WITH (fillfactor = 50);

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (9, 5, 'varde-resilience', 'Coordinated backoff and canary auto-revive tables')
ON CONFLICT (version) DO NOTHING;
