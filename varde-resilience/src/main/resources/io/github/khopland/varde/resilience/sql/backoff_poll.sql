SELECT scope_key, paused_until, reason
FROM varde.claim_backoff
WHERE scope_key = ANY (?)
  AND paused_until > ?
