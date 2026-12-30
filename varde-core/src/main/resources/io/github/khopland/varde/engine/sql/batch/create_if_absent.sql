INSERT INTO varde.task_batch (
    name, batch_key, created_at, on_complete_topic_id, on_complete_identifier, on_complete_content_type,
    on_complete_payload, on_complete_headers
)
VALUES (:name::text, :key::text, :now, :topic::int, :identifier::text, :content_type::text, :payload::bytea, :headers::jsonb)
ON CONFLICT (batch_key) WHERE batch_key IS NOT NULL AND state IN (0, 1) DO NOTHING
RETURNING batch_id
