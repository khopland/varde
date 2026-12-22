-- Creates rows, or moves the partitions that exist
INSERT INTO varde.feed AS p (feed_name, partition_name, cursor_value, lower_cursor, upper_cursor, scanned, replay_of,
                             paused_at, paused_reason)
SELECT v.feed_name, v.partition_name, v.cursor_value, v.lower_cursor, v.upper_cursor, COALESCE(v.scanned, false),
       v.replay_of, CASE WHEN v.paused_reason IS NOT NULL THEN :now END, v.paused_reason
FROM unnest(:feeds::text[], :partitions::text[], :cursors::text[], :lowers::text[], :uppers::text[], :scanned::boolean[],
            :replays::text[], :pauses::text[])
    AS v(feed_name, partition_name, cursor_value, lower_cursor, upper_cursor, scanned, replay_of, paused_reason)
ORDER BY v.feed_name, v.partition_name
ON CONFLICT (feed_name, partition_name) DO {{conflict}}
