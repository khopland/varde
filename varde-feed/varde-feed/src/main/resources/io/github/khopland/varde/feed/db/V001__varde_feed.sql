-- Varde Feed schema V001: durable partition cursors, range replays, and operator history.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

-- One row per configured feed (created when the feeds start): operator intent for the whole feed.
-- paused pauses every partition, including ones found later, without touching their own flags;
-- skip_failing is how many failing deliveries an operator allowed to be rejected (skipFailing).
CREATE TABLE IF NOT EXISTS varde.feed (
    feed_name       text PRIMARY KEY,
    paused          boolean NOT NULL DEFAULT false,
    paused_at       timestamptz,
    paused_reason   text,
    paused_by       text,
    skip_failing    integer NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- One row per feed partition (or queue lane): its runtime state. paused is the partition's own
-- pause; a partition is polled only when neither it nor its feed is paused.
CREATE TABLE IF NOT EXISTS varde.feed_partition (
    feed_name            text NOT NULL REFERENCES varde.feed (feed_name) ON DELETE CASCADE,
    partition_name       text NOT NULL,
    cursor_value         text,
    version              bigint NOT NULL DEFAULT 0,
    paused               boolean NOT NULL DEFAULT false,
    paused_at            timestamptz,
    paused_reason        text,
    paused_by            text,
    completed            boolean NOT NULL DEFAULT false,
    completed_at         timestamptz,
    initial_scan_done    boolean NOT NULL DEFAULT false,
    forward_cursor_value text,
    items_ingested       bigint NOT NULL DEFAULT 0,
    items_rejected       bigint NOT NULL DEFAULT 0,
    failures             integer NOT NULL DEFAULT 0,
    failing_since        timestamptz,
    last_error           text,
    last_polled_at       timestamptz,
    last_moved_at        timestamptz,
    updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (feed_name, partition_name)
);

CREATE TABLE IF NOT EXISTS varde.feed_seen_key (
    feed_name       text NOT NULL REFERENCES varde.feed (feed_name) ON DELETE CASCADE,
    partition_name  text NOT NULL,
    dedup_key       text NOT NULL,
    seen_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (feed_name, partition_name, dedup_key)
);

CREATE INDEX IF NOT EXISTS feed_seen_key_feed_seen_idx
    ON varde.feed_seen_key (feed_name, partition_name, seen_at DESC);

CREATE TABLE IF NOT EXISTS varde.feed_replay (
    id              text PRIMARY KEY,
    feed_name       text NOT NULL REFERENCES varde.feed (feed_name) ON DELETE CASCADE,
    partition_name  text NOT NULL,
    from_cursor     text NOT NULL,
    to_cursor       text NOT NULL,
    current_cursor  text NOT NULL,
    version         bigint NOT NULL DEFAULT 0,
    status          smallint NOT NULL DEFAULT 0, -- 0=running, 1=completed, 2=cancelled
    items_replayed  bigint NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    CONSTRAINT feed_replay_status_chk CHECK (status IN (0, 1, 2))
);

CREATE INDEX IF NOT EXISTS feed_replay_feed_status_idx
    ON varde.feed_replay (feed_name, status, created_at DESC);

CREATE TABLE IF NOT EXISTS varde.feed_history (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name       text NOT NULL,
    partition_name  text,
    action          text NOT NULL,
    detail          text,
    occurred_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS feed_history_feed_time_idx
    ON varde.feed_history (feed_name, occurred_at DESC, id DESC);
