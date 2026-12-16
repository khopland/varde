-- ============================================================================
-- Varde dynamic topic family keys (V004)
-- ============================================================================
-- Persists cluster-wide active/inactive keys for dynamic topic families so
-- nodes stay in sync via table state and Postgres LISTEN/NOTIFY.
-- ============================================================================

CREATE TABLE IF NOT EXISTS varde.topic_family_key (
    family_name  text NOT NULL,
    key_value    text NOT NULL,
    active       boolean NOT NULL DEFAULT true,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (family_name, key_value),
    CONSTRAINT topic_family_key_family_chk CHECK (char_length(family_name) > 0),
    CONSTRAINT topic_family_key_value_chk CHECK (char_length(key_value) > 0)
);

CREATE INDEX IF NOT EXISTS topic_family_key_active_idx
    ON varde.topic_family_key (family_name, key_value)
    WHERE active = true;

INSERT INTO varde.schema_version (version, description)
VALUES (4, 'Dynamic topic family keys')
ON CONFLICT (version) DO NOTHING;
