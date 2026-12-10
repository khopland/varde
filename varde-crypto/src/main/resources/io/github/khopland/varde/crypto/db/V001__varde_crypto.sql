-- Varde Crypto schema: per-subject KEK-wrapped AES-256 DEKs & GDPR crypto-shredding.
-- Note: subject_hash is HMAC-SHA256(subject_id) — raw subject IDs are never stored here.
-- Physical erasure from WAL/PITR backups completes once the Postgres backup/WAL retention window expires.
CREATE SCHEMA IF NOT EXISTS varde;

CREATE TABLE IF NOT EXISTS varde.crypto_key (
    subject_hash text NOT NULL,
    key_version  int NOT NULL,
    kek_id       text,
    wrapped_key  bytea,
    created_at   timestamptz NOT NULL DEFAULT now(),
    shredded_at  timestamptz,
    PRIMARY KEY (subject_hash, key_version),
    CONSTRAINT crypto_key_version_chk CHECK (key_version >= 0),
    CONSTRAINT crypto_key_state_chk CHECK (
        (shredded_at IS NULL AND wrapped_key IS NOT NULL AND kek_id IS NOT NULL AND key_version >= 1)
        OR (shredded_at IS NOT NULL AND wrapped_key IS NULL)
    )
);
