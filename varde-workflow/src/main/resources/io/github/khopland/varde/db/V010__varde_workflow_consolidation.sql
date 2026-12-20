-- Varde schema V010 (varde-workflow): consolidate 4 tables -> 2 (workflow_run + workflow_event).
-- 1) Folds varde.workflow_state into varde.workflow_run.state_json jsonb (preserving PayloadCodec bytea payloads).
-- 2) Folds varde.workflow_signal into varde.workflow_event (generation = -1, kind = 12, partial indexes on kind = 12).

-- 1. Fold workflow_state -> workflow_run.state_json
ALTER TABLE varde.workflow_run ADD COLUMN IF NOT EXISTS state_json jsonb;

DO $$
BEGIN
    IF to_regclass('varde.workflow_state') IS NOT NULL THEN
        UPDATE varde.workflow_run r
           SET state_json = s.agg
          FROM (
              SELECT run_id,
                     jsonb_object_agg(
                         state_key,
                         jsonb_build_object(
                             'content_type', content_type,
                             'payload_b64', encode(payload, 'base64'),
                             'updated_at', to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
                         )
                     ) AS agg
                FROM varde.workflow_state
               GROUP BY run_id
          ) s
         WHERE r.id = s.run_id
           AND r.state_json IS NULL;
    END IF;
END $$;

DROP TABLE IF EXISTS varde.workflow_state;

-- 2. Fold workflow_signal -> workflow_event (generation = -1, kind = 12)
CREATE SEQUENCE IF NOT EXISTS varde.workflow_event_signal_id_seq AS bigint;

ALTER TABLE varde.workflow_event ADD COLUMN IF NOT EXISTS signal_id bigint;
ALTER TABLE varde.workflow_event ADD COLUMN IF NOT EXISTS dedup_key text;
ALTER TABLE varde.workflow_event ADD COLUMN IF NOT EXISTS consumed_at timestamptz;
ALTER TABLE varde.workflow_event ADD COLUMN IF NOT EXISTS consumed_generation integer;
ALTER TABLE varde.workflow_event ADD COLUMN IF NOT EXISTS consumed_step_path text;

DO $$
DECLARE
    max_sig_id bigint;
BEGIN
    IF to_regclass('varde.workflow_signal') IS NOT NULL THEN
        INSERT INTO varde.workflow_event (
            run_id, generation, step_path, ordinal, kind, name, status, attempt,
            content_type, payload, created_at,
            signal_id, dedup_key, consumed_at, consumed_generation, consumed_step_path
        )
        SELECT run_id, -1, 'signal:' || id::text, 0, 12, signal_name, 0, 1,
               content_type, payload, received_at,
               id, dedup_key, consumed_at, consumed_generation, consumed_step_path
          FROM varde.workflow_signal
        ON CONFLICT (run_id, generation, step_path) DO NOTHING;

        SELECT MAX(id) INTO max_sig_id FROM varde.workflow_signal;
        IF max_sig_id IS NOT NULL THEN
            PERFORM setval('varde.workflow_event_signal_id_seq', max_sig_id, true);
        END IF;
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS workflow_event_signal_dedup_uidx
    ON varde.workflow_event (run_id, name, dedup_key)
    WHERE kind = 12 AND dedup_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS workflow_event_signal_run_idx
    ON varde.workflow_event (run_id, signal_id ASC)
    WHERE kind = 12;

CREATE INDEX IF NOT EXISTS workflow_event_signal_pending_idx
    ON varde.workflow_event (run_id, name, signal_id ASC)
    WHERE kind = 12 AND consumed_at IS NULL;

DROP TABLE IF EXISTS varde.workflow_signal;

INSERT INTO varde.schema_version (version, description)
VALUES (10, 'varde-workflow table consolidation')
ON CONFLICT (version) DO NOTHING;
