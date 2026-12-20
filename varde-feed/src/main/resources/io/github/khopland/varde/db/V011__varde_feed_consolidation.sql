-- Varde schema V011 (varde-feed): fold varde.feed_replay into varde.feed_partition.
-- Live partition rows use replay_id = '' (replay_status IS NULL); replay rows use replay_id = <id>
-- (replay_status IN (0, 1, 2)) and reuse cursor_value/lower_cursor_value/upper_cursor_value/items_ingested/completed_at.

ALTER TABLE varde.feed_partition ADD COLUMN IF NOT EXISTS replay_id text NOT NULL DEFAULT '';
ALTER TABLE varde.feed_partition ADD COLUMN IF NOT EXISTS replay_status smallint;
ALTER TABLE varde.feed_partition ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();

ALTER TABLE varde.feed_partition DROP CONSTRAINT IF EXISTS feed_partition_replay_status_chk;
ALTER TABLE varde.feed_partition ADD CONSTRAINT feed_partition_replay_status_chk CHECK (
    (replay_id = '' AND replay_status IS NULL)
    OR (replay_id <> '' AND replay_status IN (0, 1, 2))
);

ALTER TABLE varde.feed_partition DROP CONSTRAINT IF EXISTS feed_partition_pkey;
ALTER TABLE varde.feed_partition ADD CONSTRAINT feed_partition_pkey PRIMARY KEY (feed_name, partition_name, replay_id);

DO $$
BEGIN
    IF to_regclass('varde.feed_replay') IS NOT NULL THEN
        INSERT INTO varde.feed_partition (
            feed_name, partition_name, replay_id,
            lower_cursor_value, upper_cursor_value, cursor_value,
            version, replay_status, items_ingested, created_at, completed_at, updated_at
        )
        SELECT feed_name, partition_name, id,
               from_cursor, to_cursor, current_cursor,
               version, status, items_replayed, created_at, finished_at, COALESCE(finished_at, created_at)
          FROM varde.feed_replay
        ON CONFLICT (feed_name, partition_name, replay_id) DO NOTHING;
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS feed_partition_replay_id_uidx
    ON varde.feed_partition (replay_id)
    WHERE replay_id <> '';

CREATE INDEX IF NOT EXISTS feed_partition_replay_feed_status_idx
    ON varde.feed_partition (feed_name, replay_status, created_at DESC)
    WHERE replay_id <> '';

DROP TABLE IF EXISTS varde.feed_replay;

INSERT INTO varde.schema_version (version, description)
VALUES (11, 'varde-feed table consolidation')
ON CONFLICT (version) DO NOTHING;
