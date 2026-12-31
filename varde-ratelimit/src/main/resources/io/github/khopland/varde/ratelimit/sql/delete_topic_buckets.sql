-- The topic's bucket of every limit. The key of "b:mail" also ends with ":mail", so it stays while there is such a topic
DELETE FROM varde.rate_limit_bucket b
WHERE right(b.bucket_key, length(?::text) + 1) = ':' || ?::text
  AND NOT EXISTS (SELECT FROM varde.topic t
                  WHERE right(t.name, length(?::text) + 1) = ':' || ?::text
                    AND right(b.bucket_key, length(t.name) + 1) = ':' || t.name)
