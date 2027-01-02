-- Commits how attempts ended. picked holds the claim (task_id, node_id, claims, created_at) and (kind, detail, trace,
-- signature, delay_us). A kind above 0 is the outcome to finish the task with. The others put it back on the queue, unless a
-- limit or a cancel request finishes it:
-- 0=failed, -1=failed without counting it, -2=later, -3=suspend, -4=its node died, -5=its node stopped, -6=wait for the signal
-- that detail names, of which the attempt has seen what trace says. If it has got another one, it is ready at once, and
-- woken_by gets its mark (Signals.WOKEN_BY). A trace of 'unread <mark>' says that the handler has not looked at the one it had.
-- A task that this claim no longer holds returns no row. A takeover waits for no lock, and also returns what it had to leave
-- (settle_locked.sql).
WITH {{pick}},
done AS MATERIALIZED (
    SELECT {{> task/finish_columns}}, p.kind, f.failures, f.first_failed_at,
           x.outcome::smallint AS outcome,
           CASE WHEN p.kind = -4 AND x.outcome = 6 THEN 'Exceeded maximum claim limit (suspected crash loop)'
                ELSE p.detail END AS detail,
           CASE WHEN p.kind = -4 AND x.outcome = 6 THEN 'varde:crash_loop'
                ELSE p.signature END AS error_signature,
           w.signals, w.woken_by,
           :now + interval '1 microsecond' * COALESCE(CASE WHEN w.woken_by IS NOT NULL THEN 0 END,
               p.delay_us, 1000 * LEAST(r.max_ms,
               LEAST(r.max_ms, r.initial_ms * power(r.multiplier, LEAST(GREATEST(f.failures - 1, 0), 60)))
               * (1 + r.jitter * (2 * random() - 1)))) AS run_at,
           CASE WHEN p.kind IN (0, -1, 6) THEN
               -- Only the latest attempt keeps its stack trace, and only when the task has failed before or gives up: most
               -- tasks that fail do so once, and then pay nothing for it
               (CASE WHEN jsonb_array_length(q.errors) >= 20 THEN q.errors - 0 ELSE COALESCE(q.errors, '[]') END) #- '{-1,trace}'
               || (jsonb_build_object('attempt', q.claims, 'kind', CASE p.kind WHEN 6 THEN 2 ELSE -p.kind END,
                                      'node', q.node_id, 'at', :now, 'error', p.detail)
                   || CASE WHEN p.trace IS NOT NULL AND (q.errors IS NOT NULL OR x.outcome = 6)
                           THEN jsonb_build_object('trace', p.trace) ELSE '{}' END)
               ELSE q.errors END AS errors
    FROM (SELECT * FROM picked ORDER BY task_id) p
    -- One lookup for each task. A join could read the whole primary key, as complete.sql says
    CROSS JOIN LATERAL (
        SELECT r.* FROM varde.run_queue r
        WHERE r.task_id = p.task_id AND r.node_id = p.node_id AND r.claims = p.claims AND r.created_at = p.created_at
        {{lock}}
    ) q
    JOIN varde.topic t ON t.id = q.topic_id
    CROSS JOIN LATERAL (
        SELECT COALESCE((t.settings ->> 'retry_max_attempts')::int, 5) AS attempts,
               -- 100 years at most, since a time further away than Postgres can count to fails the statement
               LEAST((t.settings ->> 'retry_budget_ms')::bigint, 3153600000000) AS budget_ms,
               LEAST(COALESCE((t.settings ->> 'retry_max_ms')::float8, 300000), 3153600000000) AS max_ms,
               -- A failure that does not count must not turn into a loop without delay
               GREATEST(COALESCE((t.settings ->> 'retry_initial_ms')::float8, 1000),
                        CASE WHEN p.kind = -1 THEN 100 ELSE 0 END) AS initial_ms,
               GREATEST(COALESCE((t.settings ->> 'retry_multiplier')::float8, 2), 1) AS multiplier,
               COALESCE((t.settings ->> 'retry_jitter')::float8, 0.2) AS jitter
    ) r
    CROSS JOIN LATERAL (
        SELECT q.failures + (p.kind IN (0, 6))::int AS failures,
               CASE WHEN p.kind IN (0, 6) THEN COALESCE(q.first_failed_at, :now) ELSE q.first_failed_at END AS first_failed_at
    ) f
    CROSS JOIN LATERAL (
        SELECT s.signals, CASE WHEN s.signals ->> p.detail <> COALESCE(p.trace, '') THEN
                   CASE WHEN p.trace = 'unread ' || m.mark THEN p.trace ELSE m.mark END END AS woken_by
        FROM (SELECT CASE WHEN p.kind = -6 THEN (q.system_meta ->> 'signals')::jsonb END AS signals) s
        CROSS JOIN LATERAL (SELECT split_part(s.signals ->> p.detail, ' ', 1) AS mark) m
    ) w
    CROSS JOIN LATERAL (
        SELECT CASE WHEN p.kind > 0 THEN p.kind
                    WHEN q.cancel_requested_at IS NOT NULL THEN 2
                    WHEN p.kind = 0 AND (f.failures >= r.attempts
                         OR f.first_failed_at + interval '1 millisecond' * r.budget_ms <= :now) THEN 6
                    WHEN p.kind = -4 AND q.lease_requeues >= LEAST(GREATEST(5, r.attempts), 100) THEN 6 END AS outcome
    ) x
),
back AS (
    UPDATE varde.run_queue q
    SET node_id         = NULL,
        stage           = s.stage,
        lane_slot       = CASE WHEN t.ordering = 1 AND s.stage > 0 THEN -q.task_id END,
        run_at          = d.run_at,
        failures        = d.failures,
        first_failed_at = d.first_failed_at,
        lease_requeues  = q.lease_requeues + (d.kind = -4)::int,
        suspend_reason  = CASE WHEN d.kind = -3 OR (d.kind = -6 AND s.stage = 2) THEN d.detail END,
        -- What the attempt has seen must not end the wait
        system_meta     = CASE WHEN s.stage = 2 AND d.signals ->> d.detail IS NOT NULL
            THEN q.system_meta || jsonb_build_object('signals', (d.signals - d.detail)::text)
            WHEN d.woken_by IS NOT NULL THEN q.system_meta || jsonb_build_object('woken_by', d.woken_by)
            ELSE q.system_meta END,
        errors          = d.errors
    FROM done d
    JOIN varde.topic t ON t.id = d.topic_id
    CROSS JOIN LATERAL (SELECT CASE WHEN d.kind = -3 THEN 3 WHEN d.run_at > :now THEN 2 ELSE 0 END AS stage) s
    WHERE q.task_id = ANY (ARRAY(SELECT b.task_id FROM done b WHERE b.outcome IS NULL)) AND q.task_id = d.task_id
),
{{> task/finish_tail}},
-- A task for each dead letter of a topic with onDeadLetter, in no batch, as its batch has counted the dead letter as finished.
-- The ids are in the order of the dead letters, so that those of one key keep theirs.
follow_up AS (
    INSERT INTO varde.run_queue (
        task_id, topic_id, created_at, run_at, parent_id, root_id, replaceable, identifier, lane_key, content_type, payload,
        headers, system_meta
    )
    SELECT nextval('varde.task_id_seq'), n.*
    FROM (
        SELECT t.id, :now, :now, v.task_id, COALESCE(v.root_id, v.task_id), t.replaceable, v.identifier, {{> task/lane_key}},
               v.content_type, v.payload, v.headers, v.system_meta
        FROM (SELECT d.task_id, d.root_id, d.identifier, d.content_type, d.payload, d.headers, s.settings ->> 'on_dead_letter' AS target,
                     d.system_meta - ARRAY['revived_from', 'first_run', 'cursor', 'once', 'signals', 'woken_by'] AS system_meta
              FROM done d
              JOIN varde.topic s ON s.id = d.topic_id
              WHERE d.outcome = 6) v
        JOIN varde.topic t ON t.name = v.target
        ORDER BY v.task_id
    ) n
    RETURNING parent_id, topic_id
)
SELECT d.task_id, d.topic_id, d.outcome, d.run_at, f.topic_id AS follow_up,
       ARRAY(SELECT c.batch_id FROM counted c WHERE c.ready) AS ready_batches{{claim}}
FROM done d
LEFT JOIN follow_up f ON f.parent_id = d.task_id
{{locked}}
