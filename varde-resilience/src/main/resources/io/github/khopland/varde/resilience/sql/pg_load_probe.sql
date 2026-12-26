SELECT pg_stat_get_dead_tuples('varde.run_queue'::regclass) AS dead_tuples,
       pg_stat_get_live_tuples('varde.run_queue'::regclass) AS live_tuples,
       (SELECT count(*)::int FROM pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid()) AS active_queries,
       (SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock') AS lock_waiters,
       (SELECT count(*)::int FROM pg_stat_activity) AS total_connections,
       current_setting('max_connections')::int AS max_connections,
       (SELECT COALESCE(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), 0)::bigint
        FROM pg_stat_replication) AS max_replay_lag_bytes
