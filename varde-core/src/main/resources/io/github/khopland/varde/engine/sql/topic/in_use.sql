-- What keeps the topic from being deleted
SELECT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = :topic::int) AS queued,
       EXISTS (SELECT 1 FROM varde.task_batch b WHERE b.state IN (0, 1) AND b.on_complete_topic_id = :topic::int) AS batches,
       to_regclass('varde.schedule') IS NOT NULL AS has_schedules,
       to_regclass('varde.rate_limit_bucket') IS NOT NULL AS has_buckets,
       (SELECT min(n.name) FROM varde.node n
        WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND :topic::int = ANY (n.topics)) AS handled_by
