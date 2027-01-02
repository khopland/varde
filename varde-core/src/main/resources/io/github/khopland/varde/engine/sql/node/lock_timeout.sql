-- For a transaction of the heartbeat, which must not wait for as long as someone else's transaction stays open
SELECT set_config('lock_timeout', '1s', true)
