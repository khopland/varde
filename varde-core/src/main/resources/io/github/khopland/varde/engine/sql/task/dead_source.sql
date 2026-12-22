-- For copy.sql: takes dead letters to revive. What stays is a tombstone that the next purge removes.
source AS (
    UPDATE varde.task_outcome o
    SET outcome = 0, completed_at = COALESCE(o.dedup_until, :now)
    WHERE o.outcome = 6 AND o.task_id = ANY (ARRAY({{pick}}))
    RETURNING o.*, o.batch_id IS NOT NULL AS rejoins, o.parent_id AS copy_parent_id, o.root_id AS copy_root_id,
              1::smallint AS copy_priority,
              jsonb_build_object('revived_from', o.task_id::text, 'auto_revives', ({{revives}})::text) AS copy_meta
)
