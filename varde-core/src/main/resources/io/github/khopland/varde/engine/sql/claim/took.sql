-- How long Postgres took to find these tasks, in microseconds
(extract(epoch FROM clock_timestamp() - statement_timestamp()) * 1000000)::bigint AS took
