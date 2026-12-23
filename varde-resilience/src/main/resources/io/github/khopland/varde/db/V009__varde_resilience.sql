-- Varde schema V009 (varde-resilience): shared cluster-wide rate-limit token buckets (RateLimit.acrossNodes()).
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

CREATE TABLE IF NOT EXISTS varde.rate_limit_bucket (
    bucket_key   text PRIMARY KEY,
    tokens       double precision NOT NULL,
    refilled_at  timestamptz NOT NULL,
    last_granted integer NOT NULL DEFAULT 0
) WITH (fillfactor = 50);

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (9, 9, 'varde-resilience', 'varde-resilience tables')
ON CONFLICT (version) DO NOTHING;
