INSERT INTO varde.feed_event (log, event_id, appended_at, event_key, content_type, payload)
VALUES (:log::bigint, :id::text::uuid, :now, :key::text, :content_type::text, :payload::bytea)
