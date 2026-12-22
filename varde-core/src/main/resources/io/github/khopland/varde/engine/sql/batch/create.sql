INSERT INTO varde.task_batch (
    name, created_at, on_complete_topic_id, on_complete_identifier, on_complete_content_type, on_complete_payload,
    on_complete_headers
)
VALUES (:name::text, :now, :topic::int, :identifier::text, :content_type::text, :payload::bytea, :headers::jsonb)
RETURNING batch_id
