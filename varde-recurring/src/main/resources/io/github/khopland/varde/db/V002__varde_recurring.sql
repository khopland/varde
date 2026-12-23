-- Varde schema V002 (varde-recurring): schedules, indexed by next_fire_at for FOR UPDATE SKIP LOCKED firing.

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

CREATE INDEX IF NOT EXISTS schedule_due_idx
    ON varde.schedule (next_fire_at ASC)
    WHERE NOT paused;

INSERT INTO varde.schema_version (version, needs, module, description)
VALUES (2, 2, 'varde-recurring', 'varde-recurring tables')
ON CONFLICT (version) DO NOTHING;
