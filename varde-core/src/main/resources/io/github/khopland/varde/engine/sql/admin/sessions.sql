-- How many sessions of this server Varde's user may not look at, and how many of the queue's rows wait for VACUUM
SELECT quote_ident(current_user) AS username,
       (SELECT count(*)::int FROM pg_stat_activity a WHERE a.datname IS NOT NULL AND a.usename IS NOT NULL AND a.backend_type IS NULL) AS hidden,
       pg_stat_get_dead_tuples('varde.run_queue'::regclass) AS dead_rows
