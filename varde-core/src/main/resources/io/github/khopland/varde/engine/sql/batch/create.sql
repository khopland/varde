INSERT INTO varde.task_batch (
    name, on_complete_topic_id, on_complete_identifier, on_complete_content_type, on_complete_payload,
    on_complete_headers, created_at
)
VALUES (?, ?, ?, ?, ?, ?::jsonb, now() + (?::bigint * interval '1 microsecond'))
RETURNING batch_id
