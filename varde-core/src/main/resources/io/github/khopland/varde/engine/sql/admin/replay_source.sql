-- For copy.sql: finished tasks to run again
source AS (
    SELECT o.*, false AS rejoins, o.task_id AS copy_parent_id, COALESCE(o.root_id, o.task_id) AS copy_root_id,
           0::smallint AS copy_priority, jsonb_build_object('replayed_from', o.task_id::text) AS copy_meta
    FROM varde.task_outcome o
    WHERE o.task_id = ANY (ARRAY({{target}}))
)
