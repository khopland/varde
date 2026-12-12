WITH del AS (
    DELETE FROM varde.dead_letter d
    WHERE d.task_id = ? AND d.topic_id = ?
    RETURNING task_id, topic_id, identifier, content_type, payload, headers, system_meta, parent_id,
              root_id, batch_id
),
%s
SELECT * FROM del
