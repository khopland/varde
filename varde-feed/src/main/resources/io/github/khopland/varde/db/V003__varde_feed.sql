-- Varde schema V003 (varde-feed). Plain tables and indexes, no functions; SqlSchema rewrites it to the engine's schema.

-- One row for each feed (partition_name ''), each of its partitions, and each replay ('~replay/<id>'). A partition is
-- read while neither it nor its feed is paused; pausing the feed leaves the partitions' own rows alone.
CREATE TABLE IF NOT EXISTS varde.feed (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed_name         text NOT NULL,
    partition_name    text NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    paused_at         timestamptz,
    paused_reason     text,
    paused_by         text,
    -- A partition or a replay
    version           bigint NOT NULL DEFAULT 0, -- changes with the position, so that a poll cannot overwrite a seek
    cursor_value      text,
    lower_cursor      text, -- where a backward scan or a replay starts or ends, and its other end
    upper_cursor      text,
    scanned           boolean NOT NULL DEFAULT false, -- the first backward scan is done
    completed_at      timestamptz,
    items_ingested    bigint NOT NULL DEFAULT 0,
    items_rejected    bigint NOT NULL DEFAULT 0,
    failures          integer NOT NULL DEFAULT 0,
    failing_since     timestamptz,
    last_error        text,
    last_polled_at    timestamptz,
    last_moved_at     timestamptz,
    replay_of         text, -- a replay: the partition it reads
    cancelled         boolean NOT NULL DEFAULT false,
    -- A feed
    skip_failing      integer NOT NULL DEFAULT 0, -- how many failing entries an operator allowed to be rejected
    history           jsonb NOT NULL DEFAULT '[]', -- the latest actions, newest first
    -- A published feed: how far its events are numbered and deleted
    last_position     bigint NOT NULL DEFAULT 0,
    trimmed_position  bigint NOT NULL DEFAULT 0,
    last_published_at timestamptz,
    CONSTRAINT feed_name_uq UNIQUE (feed_name, partition_name)
) WITH (fillfactor = 70);

-- Deduplication keys. The scope is the id of the partition's row, or minus the id for keys that are forgotten when the
-- pass or burst ends (DedupScope.RUN). The keeper walks the index to find keys that are too old, and needs no heap for it.
CREATE TABLE IF NOT EXISTS varde.feed_seen_key (
    scope      bigint NOT NULL,
    seen_at    timestamptz NOT NULL,
    dedup_key  text COLLATE "C" NOT NULL,
    PRIMARY KEY (scope, dedup_key) INCLUDE (seen_at)
);

CREATE SEQUENCE IF NOT EXISTS varde.feed_event_seq;

-- Events of published feeds. An event commits with a negative position, below those appended before it. The first reader
-- after that gives it the next positive one. Positions and published_at therefore grow in the order events became
-- visible, and a reader that has passed a position cannot miss an event that commits later.
CREATE TABLE IF NOT EXISTS varde.feed_event (
    log           bigint NOT NULL, -- the published feed's id in varde.feed
    position      bigint NOT NULL DEFAULT -nextval('varde.feed_event_seq'),
    event_id      uuid NOT NULL,
    appended_at   timestamptz NOT NULL,
    published_at  timestamptz,
    event_key     text,
    content_type  text NOT NULL,
    payload       bytea NOT NULL,
    PRIMARY KEY (log, position)
);

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (3, 3, 'varde-feed', 'varde-feed tables')
ON CONFLICT (version) DO NOTHING;
