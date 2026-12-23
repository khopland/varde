-- For a statement that may read the whole queue, but hardly ever does. Postgres would take longer to compile it than to run it.
SELECT set_config('jit', 'off', true)
