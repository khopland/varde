INSERT INTO varde.feed_event (log, event_id, appended_at, event_key, content_type, payload)
SELECT :log::bigint, gen_random_uuid(), :now, u.event_key, :content_type::text, u.payload
FROM unnest(:keys::text[], :payloads::bytea[]) WITH ORDINALITY AS u(event_key, payload, n)
ORDER BY u.n
