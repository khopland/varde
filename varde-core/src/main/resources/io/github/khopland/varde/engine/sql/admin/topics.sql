SELECT t.*, (t.settings ->> 'dead_letter_auto_revive_ms')::bigint AS revive_ms, (t.settings ->> 'dead_letter_max_revives')::int AS max_revives
FROM varde.topic t
ORDER BY t.name
