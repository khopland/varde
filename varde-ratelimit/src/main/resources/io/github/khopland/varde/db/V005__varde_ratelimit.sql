-- Varde schema V005 (varde-ratelimit): cluster-wide rate-limit token buckets and live overrides.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

CREATE TABLE IF NOT EXISTS varde.rate_limit_bucket (
    bucket_key  text PRIMARY KEY,
    tokens      double precision NOT NULL,
    refilled_at timestamptz NOT NULL
) WITH (fillfactor = 50);

CREATE TABLE IF NOT EXISTS varde.rate_limit_override (
    topic_name  text PRIMARY KEY,
    permits     int NOT NULL,
    per_ms      bigint NOT NULL,
    burst       int NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    updated_by  text,
    revision    bigint NOT NULL DEFAULT 1
);

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (5, 5, 'varde-ratelimit', 'varde-ratelimit tables')
ON CONFLICT (version) DO NOTHING;
