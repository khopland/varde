-- Takes the canary lease of a topic if nobody has it, its cooldown is over, or the node that had it has let it expire.
INSERT INTO varde.canary_revive (topic, state, owner_node_id, lease_until, updated_at)
VALUES (?, 1, ?, ?, ?)
ON CONFLICT (topic) DO UPDATE
SET state         = 1,
    owner_node_id = EXCLUDED.owner_node_id,
    lease_until   = EXCLUDED.lease_until,
    updated_at    = EXCLUDED.updated_at
WHERE CASE varde.canary_revive.state
          WHEN 0 THEN true
          WHEN 3 THEN COALESCE(varde.canary_revive.cooldown_until, 'epoch'::timestamptz) <= EXCLUDED.updated_at
          ELSE COALESCE(varde.canary_revive.lease_until, 'epoch'::timestamptz) <= EXCLUDED.updated_at
      END
RETURNING consecutive_failures
