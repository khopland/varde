err_in AS (
    SELECT e.id, e.attempt, e.topic_id, e.kind, e.err
    FROM unnest(?::bigint[], ?::int4[], ?::int4[], ?::int2[], ?::text[])
         AS e(id, attempt, topic_id, kind, err)
),
ins_err AS (
    INSERT INTO varde.task_attempt_error (task_id, attempt, topic_id, failed_at, node_id, kind, error)
    SELECT e.id, e.attempt, e.topic_id, ?::timestamptz, ?::bigint, e.kind, e.err
    FROM err_in e
    ON CONFLICT (task_id, attempt) DO NOTHING
),
trim_err AS (
    DELETE FROM varde.task_attempt_error x
    USING err_in e
    WHERE x.task_id = e.id
      AND e.attempt > %1$d
      AND x.attempt <= e.attempt - %1$d
)
