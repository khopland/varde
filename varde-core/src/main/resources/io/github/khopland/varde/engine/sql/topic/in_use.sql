-- What keeps the topic from being deleted
SELECT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = :topic::int) AS queued,
       EXISTS (SELECT 1 FROM varde.task_batch b WHERE b.state IN (0, 1) AND b.on_complete_topic_id = :topic::int) AS batches,
       to_regclass('varde.schedule') IS NOT NULL AS has_schedules,
       to_regclass('varde.rate_limit_bucket') IS NOT NULL AS has_buckets
