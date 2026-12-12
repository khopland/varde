-- Varde Feed schema V001: durable partition cursors, range replays, and operator history.
-- Pure DDL (zero PL/pgSQL functions); rewritten to the engine's schema by SqlSchema.

CREATE TABLE IF NOT EXISTS varde.feed_partition (
    feed_name       text NOT NULL,
    partition_name  text NOT NULL,
    cursor_value    text,
    version         bigint NOT NULL DEFAULT 0,
    paused          boolean NOT NULL DEFAULT false,
    items_ingested  bigint NOT NULL DEFAULT 0,
    items_rejected  bigint NOT NULL DEFAULT 0,
    failures        integer NOT NULL DEFAULT 0,
    failing_since   timestamptz,
    last_error      text,
    last_polled_at  timestamptz,
    last_moved_at   timestamptz,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (feed_name, partition_name)
);

-- Feed-wide state: a feed paused as a whole stays paused for partitions discovered later;
-- skip_failing is how many failing deliveries an operator allowed to be rejected (skipFailing).
CREATE TABLE IF NOT EXISTS varde.feed_state (
    feed_name       text PRIMARY KEY,
    paused          boolean NOT NULL DEFAULT false,
    skip_failing    integer NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS varde.feed_replay (
    id              text PRIMARY KEY,
    feed_name       text NOT NULL,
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
