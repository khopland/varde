-- Varde Feed schema V002: pause metadata, backward/one-shot completion state, and persistent deduplication.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

ALTER TABLE varde.feed
    ADD COLUMN IF NOT EXISTS paused_at     timestamptz,
    ADD COLUMN IF NOT EXISTS paused_reason text,
    ADD COLUMN IF NOT EXISTS paused_by     text;

ALTER TABLE varde.feed_partition
    ADD COLUMN IF NOT EXISTS paused_at            timestamptz,
    ADD COLUMN IF NOT EXISTS paused_reason        text,
    ADD COLUMN IF NOT EXISTS paused_by            text,
    ADD COLUMN IF NOT EXISTS completed            boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS completed_at         timestamptz,
    ADD COLUMN IF NOT EXISTS initial_scan_done    boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS forward_cursor_value text;

CREATE TABLE IF NOT EXISTS varde.feed_seen_key (
    feed_name       text NOT NULL REFERENCES varde.feed (feed_name) ON DELETE CASCADE,
    partition_name  text NOT NULL,
    dedup_key       text NOT NULL,
    seen_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (feed_name, partition_name, dedup_key)
);

CREATE INDEX IF NOT EXISTS feed_seen_key_feed_seen_idx
    ON varde.feed_seen_key (feed_name, partition_name, seen_at DESC);
