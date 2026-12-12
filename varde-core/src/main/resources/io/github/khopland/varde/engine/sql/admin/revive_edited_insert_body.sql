INSERT INTO varde.task_body (
    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
    parent_id, root_id
) VALUES (
    ?, ?, ?, ?, ?, ?, CAST(? AS jsonb),
    CAST(? AS jsonb) || jsonb_build_object('revived_from', ?::bigint, 'payload_edited', true),
    ?, ?
)
