-- What to know of the topics that a node starts with. Counts up to :most dead letters of each.
SELECT t.id, t.paused_at IS NOT NULL AS paused,
       (SELECT count(*)::int
        FROM (SELECT 1 FROM varde.task_outcome o WHERE o.topic_id = t.id AND o.outcome = 6 LIMIT :most::int) d) AS dead_letters
FROM varde.topic t
WHERE t.id = ANY (:topics::int[])
