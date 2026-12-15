INSERT INTO varde.batch (
    id, created_at, total, pending, on_completed, on_exhausted, on_discarded, on_cancelled
) VALUES (?, (now() + (?::bigint * interval '1 microsecond')), ?, ?, ?, ?, ?, ?)
