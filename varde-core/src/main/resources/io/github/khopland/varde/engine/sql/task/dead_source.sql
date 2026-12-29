-- For copy.sql: takes dead letters to revive. What stays is a tombstone that the next purge removes.
source AS (
    UPDATE varde.task_outcome o
    SET outcome = 0, completed_at = COALESCE(o.dedup_until, :now)
    WHERE o.outcome = 6 AND o.task_id = ANY (ARRAY({{pick}}))
    RETURNING o.*, o.batch_id IS NOT NULL AS rejoins, o.parent_id AS copy_parent_id, o.root_id AS copy_root_id,
              1::smallint AS copy_priority,
              jsonb_strip_nulls(jsonb_build_object('cursor', o.system_meta ->> 'cursor', 'once', o.system_meta ->> 'once',
                  'signals', o.system_meta ->> 'signals', 'revived_from', o.task_id::text,
                  -- What Task.idempotencyKey() is made of, which stays that of the first task
                  'first_run', COALESCE(o.system_meta ->> 'first_run',
                      o.task_id || ':' || (extract(epoch FROM o.created_at) * 1000000)::bigint))) AS copy_meta
)
