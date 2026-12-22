-- Adds an action to the feed's history and keeps the latest 100
UPDATE varde.feed f
SET history = jsonb_path_query_array(jsonb_build_object(
        'id', COALESCE((f.history -> 0 ->> 'id')::bigint, 0) + 1, 'partitionName', :partition::text,
        'action', :action::text, 'detail', :detail::text, 'occurredAt', :now) || f.history, '$[0 to 99]')
WHERE f.feed_name = :feed::text AND f.partition_name = ''
