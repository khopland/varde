INSERT INTO varde.batch (id, created_at, finished_at, result, total, pending, on_completed)
VALUES (?, (now() + (?::bigint * interval '1 microsecond')),
        (now() + (?::bigint * interval '1 microsecond')), 1, 0, 0, ?)
