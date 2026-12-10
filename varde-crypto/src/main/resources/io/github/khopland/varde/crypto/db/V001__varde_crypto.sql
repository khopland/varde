-- Varde Crypto schema: real SQL table for per-subject AES-256 keys & crypto-shredding.
CREATE SCHEMA IF NOT EXISTS varde;

CREATE TABLE IF NOT EXISTS varde.crypto_key (
    subject_id   text PRIMARY KEY,
    key_material bytea,
    created_at   timestamptz NOT NULL DEFAULT now(),
    shredded_at  timestamptz,
    CONSTRAINT crypto_key_state_chk CHECK (
        (shredded_at IS NULL AND key_material IS NOT NULL)
        OR (shredded_at IS NOT NULL AND key_material IS NULL)
    )
);
