-- What keeps the topic from being deleted
SELECT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = :topic::int) AS queued,
       EXISTS (SELECT 1 FROM varde.task_batch b WHERE b.state IN (0, 1) AND b.on_complete_topic_id = :topic::int) AS batches,
       ARRAY(SELECT s.name FROM varde.topic s JOIN varde.topic t ON t.name = s.settings ->> 'on_dead_letter'
             WHERE t.id = :topic::int ORDER BY s.name) AS dead_letters_of,
       to_regclass('varde.schedule') IS NOT NULL AS has_schedules,
       (SELECT min(n.name) FROM varde.node n
        WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND :topic::int = ANY (n.topics)) AS handled_by
