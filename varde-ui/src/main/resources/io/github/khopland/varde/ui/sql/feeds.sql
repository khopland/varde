SELECT COALESCE(json_agg(s), '[]')
FROM (
    {{> feed_summary}}
    GROUP BY f.id
    ORDER BY f.feed_name
    LIMIT 500
) s
