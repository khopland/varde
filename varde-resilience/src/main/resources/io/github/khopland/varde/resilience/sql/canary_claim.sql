-- Atomically acquires the canary lease for a topic if it is idle, its cooldown has expired, or its previous owner's lease expired.
INSERT INTO varde.canary_revive (topic, state, owner_node_id, lease_until, updated_at)
VALUES (?, 1, ?, ?, ?)
ON CONFLICT (topic) DO UPDATE
SET state         = 1,
    owner_node_id = EXCLUDED.owner_node_id,
    lease_until   = EXCLUDED.lease_until,
    updated_at    = EXCLUDED.updated_at
WHERE varde.canary_revive.state = 0
   OR (varde.canary_revive.state = 3 AND COALESCE(varde.canary_revive.cooldown_until, 'epoch'::timestamptz) <= EXCLUDED.updated_at)
   OR COALESCE(varde.canary_revive.lease_until, 'epoch'::timestamptz) <= EXCLUDED.updated_at
RETURNING consecutive_failures
