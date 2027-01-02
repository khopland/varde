-- A failover to a standby that lacks the last commits sets the sequence back, and the id of a lost batch must not come back:
-- whoever opened it may still push into it. So an id is the time in ms (until 2090 in the 53 bits that JavaScript can hold),
-- and then the sequence. The batches stay in the order they were opened.
INSERT INTO varde.task_batch (
    batch_id, name, created_at, on_complete_topic_id, on_complete_identifier, on_complete_content_type, on_complete_payload,
    on_complete_headers
)
VALUES (
    ((extract(epoch FROM clock_timestamp()) * 1000)::bigint - 1600000000000) * 4096 + nextval('varde.task_batch_batch_id_seq') % 4096,
    :name::text, :now, :topic::int, :identifier::text, :content_type::text, :payload::bytea, :headers::jsonb
)
RETURNING batch_id
