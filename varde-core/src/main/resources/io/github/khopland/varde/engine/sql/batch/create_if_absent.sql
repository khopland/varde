-- The id is made as in create.sql
INSERT INTO varde.task_batch (
    batch_id, name, batch_key, created_at, on_complete_topic_id, on_complete_identifier, on_complete_content_type,
    on_complete_payload, on_complete_headers
)
VALUES (
    ((extract(epoch FROM clock_timestamp()) * 1000)::bigint - 1600000000000) * 4096 + nextval('varde.task_batch_batch_id_seq') % 4096,
    :name::text, :key::text, :now, :topic::int, :identifier::text, :content_type::text, :payload::bytea, :headers::jsonb
)
ON CONFLICT (batch_key) WHERE batch_key IS NOT NULL AND state IN (0, 1) DO NOTHING
RETURNING batch_id
