INSERT INTO varde.claim_backoff (scope_key, paused_until, reason, reported_by, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (scope_key) DO UPDATE
SET paused_until = GREATEST(varde.claim_backoff.paused_until, EXCLUDED.paused_until),
    reason       = CASE WHEN EXCLUDED.paused_until >= varde.claim_backoff.paused_until
                        THEN EXCLUDED.reason ELSE varde.claim_backoff.reason END,
    reported_by  = EXCLUDED.reported_by,
    updated_at   = EXCLUDED.updated_at
RETURNING paused_until
