-- Varde Recurring schema: real SQL table indexed by next_fire_at for FOR UPDATE SKIP LOCKED firing.
CREATE SCHEMA IF NOT EXISTS varde;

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
    CONSTRAINT schedule_spec_chk CHECK (
        (cron_expr IS NOT NULL AND interval_ms IS NULL)
        OR (cron_expr IS NULL AND interval_ms IS NOT NULL AND interval_ms > 0)
    )
);

CREATE INDEX IF NOT EXISTS schedule_due_idx
    ON varde.schedule (next_fire_at ASC)
    WHERE NOT paused;
