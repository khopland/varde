-- Varde schema V008: core table consolidation.
-- 1) Folds varde.topic_rate_limit (1:1 with topic) into varde.topic.rate_limit jsonb.
-- 2) Drops varde.rate_limit_bucket from core; varde-resilience owns it in V009__varde_resilience.sql so core-only
--    installs do not create it.

ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS rate_limit jsonb;

ALTER TABLE varde.topic DROP CONSTRAINT IF EXISTS topic_rate_limit_chk;
ALTER TABLE varde.topic ADD CONSTRAINT topic_rate_limit_chk CHECK (
    rate_limit IS NULL OR (
        jsonb_typeof(rate_limit) = 'object'
        AND (rate_limit->>'permits')::int >= 1
        AND (rate_limit->>'per_ms')::bigint >= 1
        AND (rate_limit->>'burst')::int >= 1
        AND (rate_limit->>'revision')::bigint >= 1
        AND rate_limit ? 'updated_at'
    )
);

-- Migrate any existing per-topic rate-limit overrides into varde.topic before dropping topic_rate_limit.
DO $$
BEGIN
    IF to_regclass('varde.topic_rate_limit') IS NOT NULL THEN
        UPDATE varde.topic t
           SET rate_limit = jsonb_strip_nulls(jsonb_build_object(
                   'permits', r.permits,
                   'per_ms', r.per_ms,
                   'burst', r.burst,
                   'updated_at', to_char(r.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                   'updated_by', r.updated_by,
                   'revision', r.revision
               ))
          FROM varde.topic_rate_limit r
         WHERE t.name = r.topic_name
           AND t.rate_limit IS NULL;
    END IF;
END $$;

DROP TABLE IF EXISTS varde.topic_rate_limit;
DROP TABLE IF EXISTS varde.rate_limit_bucket;

INSERT INTO varde.schema_version (version, description)
VALUES (8, 'Core table consolidation')
ON CONFLICT (version) DO NOTHING;
