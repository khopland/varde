-- Moves a piece of a topic's finished tasks to the one it is merged into
UPDATE varde.task_outcome v
SET topic_id    = o.merged_into,
    system_meta = CASE WHEN v.outcome > 0 THEN jsonb_build_object('key_topic', o.first_name) || COALESCE(v.system_meta, '{}') END
FROM varde.topic o
WHERE o.id = :topic::int
  AND v.ctid = ANY (ARRAY(
      SELECT x.ctid
      FROM varde.task_outcome x
      WHERE x.topic_id = :topic::int
      ORDER BY x.outcome, x.completed_at DESC, x.task_id DESC
      LIMIT (SELECT :limit::int)
  ))
RETURNING v.task_id
