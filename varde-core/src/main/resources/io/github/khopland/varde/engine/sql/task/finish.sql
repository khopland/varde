-- Finishes tasks that do not run: cancelled, superseded and expired ones
WITH done AS MATERIALIZED (
    SELECT {{> task/finish_columns}}, {{outcome}}::smallint AS outcome, NULL::text AS detail, NULL::text AS error_signature, q.failures, q.errors
    FROM varde.run_queue q
    WHERE q.node_id IS NULL AND {{where}}
    ORDER BY {{order}}
    LIMIT :limit::int
    FOR UPDATE {{wait}}
),
{{> task/finish_tail}}
SELECT d.topic_id, count(*)::int AS tasks, ARRAY(SELECT c.batch_id FROM counted c WHERE c.ready) AS ready_batches
FROM done d
GROUP BY d.topic_id
