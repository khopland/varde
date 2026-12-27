DELETE FROM varde.rate_limit_override
WHERE topic_name = ? AND (?::bigint IS NULL OR revision = ?::bigint)
