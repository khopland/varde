-- Takes the tasks in done that have an outcome off the queue, keeps those that the topic retains, and counts them in
-- their batches. done has locked the tasks, and has the columns in finish_columns.
gone AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id = ANY (ARRAY(SELECT d.task_id FROM done d WHERE d.outcome IS NOT NULL))
),
kept AS (
    INSERT INTO varde.task_outcome (
        task_id, topic_id, created_at, completed_at, outcome, claims, failures, parent_id, root_id, batch_id, identifier,
        content_type, last_error, error_signature, payload, headers, system_meta, errors, dedup_key, dedup_until
    )
    SELECT g.task_id, g.topic_id, g.created_at, CASE WHEN k.outcome > 0 THEN :now ELSE g.dedup_until END, k.outcome,
           g.claims, g.failures, g.parent_id, g.root_id, g.batch_id, g.identifier, g.content_type, g.detail,
           CASE WHEN k.outcome = 6 THEN g.error_signature END,
           CASE WHEN k.outcome > 0 THEN g.payload END, CASE WHEN k.outcome > 0 THEN g.headers END,
           CASE WHEN k.outcome > 0 THEN g.system_meta END, CASE WHEN k.outcome > 0 THEN g.errors END,
           CASE WHEN g.dedup_until > :now THEN g.dedup_key END, CASE WHEN g.dedup_until > :now THEN g.dedup_until END
    FROM done g
    JOIN varde.topic t ON t.id = g.topic_id
    CROSS JOIN LATERAL (
        SELECT CASE WHEN g.outcome = 6 OR t.retention[g.outcome] > 0 THEN g.outcome ELSE 0 END AS outcome
    ) k
    WHERE g.outcome IS NOT NULL AND (k.outcome > 0 OR g.dedup_until > :now)
),
counted AS (
    UPDATE varde.task_batch b
    SET pending_count     = b.pending_count - c.finished,
        succeeded_count   = b.succeeded_count + c.succeeded,
        cancelled_count   = b.cancelled_count + c.cancelled,
        expired_count     = b.expired_count + c.expired,
        filtered_count    = b.filtered_count + c.filtered,
        dead_letter_count = b.dead_letter_count + c.dead
    FROM (SELECT g.batch_id, count(*)::int AS finished,
                 (count(*) FILTER (WHERE g.outcome = 1))::int AS succeeded,
                 (count(*) FILTER (WHERE g.outcome = 2))::int AS cancelled,
                 (count(*) FILTER (WHERE g.outcome = 3))::int AS expired,
                 (count(*) FILTER (WHERE g.outcome = 5))::int AS filtered,
                 (count(*) FILTER (WHERE g.outcome = 6))::int AS dead
          FROM done g
          WHERE g.outcome IS NOT NULL AND g.batch_id IS NOT NULL
          GROUP BY g.batch_id
          ORDER BY g.batch_id) c
    WHERE b.batch_id = ANY (ARRAY(SELECT x.batch_id FROM done x WHERE x.outcome IS NOT NULL AND x.batch_id IS NOT NULL))
      AND b.batch_id = c.batch_id
    RETURNING b.batch_id, b.state = 1 AND b.pending_count = 0 AS ready
)
