SELECT pg_stat_get_dead_tuples('varde.run_queue'::regclass) AS dead_tuples,
       pg_stat_get_live_tuples('varde.run_queue'::regclass) AS live_tuples,
       (SELECT count(*)::int FROM pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid()) AS active_queries,
       (SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock') AS lock_waiters,
       (SELECT count(*)::int FROM pg_stat_activity) AS total_connections,
       current_setting('max_connections')::int AS max_connections,
       0::bigint AS max_replay_lag_bytes
