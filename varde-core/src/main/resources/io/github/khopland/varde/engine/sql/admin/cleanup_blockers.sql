-- What keeps VACUUM from removing the queue's dead rows, the oldest first: what still has a snapshot from before they died.
-- A transaction that has written counts in any database, since the snapshots taken in this one are no newer than it. One
-- that only reads counts here, and so does a standby that sends feedback, which has no database. Of a session that this
-- user may not see, Postgres tells neither the start nor the state nor the kind, but still these two ids. Those without a
-- user are processes of Postgres itself, such as autovacuum: they take a snapshot for a moment, which looks as old as the
-- oldest transaction then is. The clock is the real one, as that is the one that sessions have.
SELECT b.*, (EXTRACT(EPOCH FROM now() - b.since) * 1000)::bigint AS open_ms
FROM (
    SELECT CASE WHEN a.datid IS NULL THEN 'STANDBY' ELSE 'SESSION' END AS kind, a.pid, a.usename::text AS username,
           COALESCE(NULLIF(a.application_name, ''), a.backend_type) AS name, a.state, a.datname::text AS database, a.xact_start AS since,
           GREATEST(age(a.backend_xid), age(a.backend_xmin)) AS transactions, a.backend_type IS NULL AS hidden,
           COALESCE(age(a.backend_xid) >= age(a.backend_xmin), a.backend_xid IS NOT NULL) AS owns
    FROM pg_stat_activity a
    WHERE a.pid <> pg_backend_pid()
      AND (a.usename IS NOT NULL OR a.backend_type IS NOT NULL)
      AND (a.backend_xid IS NOT NULL
           OR (a.backend_xmin IS NOT NULL AND (a.datname = current_database()
               OR (a.datid IS NULL AND COALESCE(a.backend_type = 'walsender', true)))))
      AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_vacuum v WHERE v.pid = a.pid)
    UNION ALL
    SELECT 'PREPARED', NULL, p.owner::text, p.gid, NULL, p.database::text, p.prepared, age(p.transaction), false, true
    FROM pg_prepared_xacts p
    UNION ALL
    SELECT 'SLOT', s.active_pid, NULL, s.slot_name::text, NULL, NULL, NULL, age(s.xmin), false, false
    FROM pg_replication_slots s
    WHERE s.xmin IS NOT NULL
) b
-- A session that is still starting up has a catalog snapshot (so backend_xmin can look as old as the oldest real blocker)
-- before xact_start is set, so only hidden sessions, standbys and slots fall back to the transaction count.
WHERE b.since <= now() - make_interval(secs => :open_ms::bigint / 1000.0)
   OR (b.since IS NULL AND (b.hidden OR (b.kind <> 'SESSION' AND b.transactions >= :transactions::int)))
-- A snapshot is as old as the oldest transaction that was open when it was taken, so the one whose transaction it is goes first
ORDER BY b.hidden AND b.transactions < :transactions::int, b.since NULLS LAST, b.transactions DESC, b.owns DESC
LIMIT :most::int
