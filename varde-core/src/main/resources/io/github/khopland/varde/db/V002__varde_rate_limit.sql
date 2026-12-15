-- ============================================================================
-- Varde topic rate-limit overrides (V002)
-- ============================================================================
-- Cluster-wide live overrides for RateLimit extensions. When a row exists for
-- a topic (or shared RateLimit name), RateLimit with syncFromDatabase() uses
-- it instead of the code-configured default; deleting the row reverts to the
-- code default.
-- ============================================================================

CREATE TABLE IF NOT EXISTS varde.topic_rate_limit (
    topic_name  text PRIMARY KEY,
    permits     int NOT NULL,
    per_ms      bigint NOT NULL,
    burst       int NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT topic_rate_limit_permits_chk CHECK (permits >= 1),
    CONSTRAINT topic_rate_limit_per_chk CHECK (per_ms >= 1),
    CONSTRAINT topic_rate_limit_burst_chk CHECK (burst >= 1)
);

INSERT INTO varde.schema_version (version, description)
VALUES (2, 'Topic rate limit overrides')
ON CONFLICT (version) DO NOTHING;
