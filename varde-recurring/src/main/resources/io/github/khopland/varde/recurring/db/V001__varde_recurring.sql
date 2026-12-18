-- Varde Recurring schema: real SQL table indexed by next_fire_at for FOR UPDATE SKIP LOCKED firing.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'varde') THEN
        CREATE SCHEMA varde;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS varde.schedule (
    name           text PRIMARY KEY,
    topic_name     text NOT NULL,
    identifier     text NOT NULL,
    cron_expr      text,
    interval_ms    bigint,
    zone_id        text NOT NULL DEFAULT 'UTC',
    content_type   text NOT NULL DEFAULT 'text',
    payload        bytea,
    headers        jsonb NOT NULL DEFAULT '{}'::jsonb,
    paused         boolean NOT NULL DEFAULT false,
    next_fire_at   timestamptz NOT NULL,
    last_fired_at  timestamptz,
    updated_at     timestamptz NOT NULL,
    -- The slot a failed firing was due in while next_fire_at holds its retry time; keeps fixed rates on their grid.
    phase_at       timestamptz,
    CONSTRAINT schedule_spec_chk CHECK (
        (cron_expr IS NOT NULL AND interval_ms IS NULL)
        OR (cron_expr IS NULL AND interval_ms IS NOT NULL AND interval_ms > 0)
    )
);

-- Added after 0.1.0. Checked first: ALTER TABLE locks out running schedulers even when the column is there.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
         WHERE attrelid = 'varde.schedule'::regclass AND attname = 'phase_at' AND NOT attisdropped
    ) THEN
        ALTER TABLE varde.schedule ADD COLUMN phase_at timestamptz;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS schedule_due_idx
    ON varde.schedule (next_fire_at ASC)
    WHERE NOT paused;
