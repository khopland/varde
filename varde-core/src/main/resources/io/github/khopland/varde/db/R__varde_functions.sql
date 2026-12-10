-- Varde core state machine functions (single source of truth for JVM & SQL workers).
-- INVARIANT: Every state-mutating function MUST be VOLATILE PL/pgSQL (provolatile = 'v'),
-- and any read that must observe post-lock state MUST execute in a separate statement after the lock.

-- ---------------------------------------------------------------------------
-- Topic registration & non-destructive create-if-missing (M1)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._get_or_create_topic(
    p_name text
) RETURNS smallint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_id smallint;
BEGIN
    SELECT id INTO v_id FROM varde.topic WHERE name = p_name;
    IF v_id IS NOT NULL THEN
        RETURN v_id;
    END IF;

    INSERT INTO varde.topic (name, created_at)
    VALUES (p_name, varde.tx_now())
    ON CONFLICT (name) DO NOTHING;

    SELECT id INTO v_id FROM varde.topic WHERE name = p_name;
    RETURN v_id;
END;
$$;

DROP FUNCTION IF EXISTS varde._ensure_topic(
    text, smallint, boolean, int, bigint, double precision, bigint, double precision, int, bigint, int
);

CREATE OR REPLACE FUNCTION varde._ensure_topic(
    p_name                     text,
    p_ordering                 smallint DEFAULT 0,
    p_block_lane_on_dl         boolean  DEFAULT false,
    p_max_active_per_group     int      DEFAULT 0,
    p_retry_initial_ms         bigint   DEFAULT 1000,
    p_retry_multiplier         double precision DEFAULT 2.0,
    p_retry_max_ms             bigint   DEFAULT 300000,
    p_retry_jitter             double precision DEFAULT 0.2,
    p_retry_max_attempts       int      DEFAULT 5,
    p_retry_budget_ms          bigint   DEFAULT NULL,
    p_succeeded_retention_days int      DEFAULT 7,
    p_settings_version         int      DEFAULT 0
) RETURNS smallint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_id    smallint;
    v_row   varde.topic%ROWTYPE;
    v_diffs text[] := '{}';
BEGIN
    IF p_settings_version IS NULL OR p_settings_version < 0 THEN
        RAISE EXCEPTION 'Topic "%" settings_version must be >= 0 (got %)', p_name, p_settings_version
            USING ERRCODE = '22023';
    END IF;

    LOOP
        SELECT * INTO v_row
        FROM varde.topic
        WHERE name = p_name
        FOR UPDATE;

        IF FOUND THEN
            EXIT;
        END IF;

        INSERT INTO varde.topic (
            name, ordering, block_lane_on_dead_letter, max_active_per_group,
            retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
            retry_max_attempts, retry_budget_ms, succeeded_retention_days,
            settings_version, created_at
        ) VALUES (
            p_name, p_ordering, p_block_lane_on_dl, p_max_active_per_group,
            p_retry_initial_ms, p_retry_multiplier, p_retry_max_ms, p_retry_jitter,
            p_retry_max_attempts, p_retry_budget_ms, p_succeeded_retention_days,
            p_settings_version, varde.tx_now()
        )
        ON CONFLICT (name) DO NOTHING
        RETURNING id INTO v_id;

        IF v_id IS NOT NULL THEN
            RETURN v_id;
        END IF;
    END LOOP;

    -- Adopt initial settings onto a producer-created stub (settings_version IS NULL) or upgrade to a higher version.
    IF v_row.settings_version IS NULL OR p_settings_version > v_row.settings_version THEN
        UPDATE varde.topic
        SET ordering                  = p_ordering,
            block_lane_on_dead_letter = p_block_lane_on_dl,
            max_active_per_group      = p_max_active_per_group,
            retry_initial_ms          = p_retry_initial_ms,
            retry_multiplier          = p_retry_multiplier,
            retry_max_ms              = p_retry_max_ms,
            retry_jitter              = p_retry_jitter,
            retry_max_attempts        = p_retry_max_attempts,
            retry_budget_ms           = p_retry_budget_ms,
            succeeded_retention_days  = p_succeeded_retention_days,
            settings_version          = p_settings_version
        WHERE id = v_row.id;

        IF v_row.ordering IS DISTINCT FROM p_ordering THEN
            IF p_ordering = 1 THEN
                UPDATE varde.run_queue
                SET lane_shard = (hashtext(identifier) & 63)::smallint
                WHERE topic_id = v_row.id AND lane_shard IS NULL;
            ELSE
                UPDATE varde.run_queue
                SET lane_shard = NULL
                WHERE topic_id = v_row.id AND lane_shard IS NOT NULL;
            END IF;
        END IF;

        RETURN v_row.id;
    END IF;

    -- Lower version (older node restarting during a rolling deploy): keep DB row intact; health() reports DEGRADED.
    IF p_settings_version < v_row.settings_version THEN
        RETURN v_row.id;
    END IF;

    -- Same version: settings must match exactly, otherwise fail startup fast.
    IF v_row.ordering IS DISTINCT FROM p_ordering THEN
        v_diffs := array_append(v_diffs, format('ordering (local=%s, db=%s)', p_ordering, v_row.ordering));
    END IF;
    IF v_row.block_lane_on_dead_letter IS DISTINCT FROM p_block_lane_on_dl THEN
        v_diffs := array_append(v_diffs, format('block_lane_on_dead_letter (local=%s, db=%s)', p_block_lane_on_dl, v_row.block_lane_on_dead_letter));
    END IF;
    IF v_row.max_active_per_group IS DISTINCT FROM p_max_active_per_group THEN
        v_diffs := array_append(v_diffs, format('max_active_per_group (local=%s, db=%s)', p_max_active_per_group, v_row.max_active_per_group));
    END IF;
    IF v_row.retry_initial_ms IS DISTINCT FROM p_retry_initial_ms THEN
        v_diffs := array_append(v_diffs, format('retry_initial_ms (local=%s, db=%s)', p_retry_initial_ms, v_row.retry_initial_ms));
    END IF;
    IF v_row.retry_multiplier IS DISTINCT FROM p_retry_multiplier THEN
        v_diffs := array_append(v_diffs, format('retry_multiplier (local=%s, db=%s)', p_retry_multiplier, v_row.retry_multiplier));
    END IF;
    IF v_row.retry_max_ms IS DISTINCT FROM p_retry_max_ms THEN
        v_diffs := array_append(v_diffs, format('retry_max_ms (local=%s, db=%s)', p_retry_max_ms, v_row.retry_max_ms));
    END IF;
    IF v_row.retry_jitter IS DISTINCT FROM p_retry_jitter THEN
        v_diffs := array_append(v_diffs, format('retry_jitter (local=%s, db=%s)', p_retry_jitter, v_row.retry_jitter));
    END IF;
    IF v_row.retry_max_attempts IS DISTINCT FROM p_retry_max_attempts THEN
        v_diffs := array_append(v_diffs, format('retry_max_attempts (local=%s, db=%s)', p_retry_max_attempts, v_row.retry_max_attempts));
    END IF;
    IF v_row.retry_budget_ms IS DISTINCT FROM p_retry_budget_ms THEN
        v_diffs := array_append(v_diffs, format('retry_budget_ms (local=%s, db=%s)', COALESCE(p_retry_budget_ms::text, 'null'), COALESCE(v_row.retry_budget_ms::text, 'null')));
    END IF;
    IF v_row.succeeded_retention_days IS DISTINCT FROM p_succeeded_retention_days THEN
        v_diffs := array_append(v_diffs, format('succeeded_retention_days (local=%s, db=%s)', p_succeeded_retention_days, v_row.succeeded_retention_days));
    END IF;

    IF COALESCE(array_length(v_diffs, 1), 0) > 0 THEN
        RAISE EXCEPTION 'Topic "%" settings conflict at settings_version % (%). Bump settingsVersion to update stored topic settings.',
            p_name, p_settings_version, array_to_string(v_diffs, '; ')
            USING ERRCODE = 'P0412';
    END IF;

    RETURN v_row.id;
END;
$$;

-- ---------------------------------------------------------------------------
-- Node lifecycle, unified 1-RT heartbeat tick, and live-node orphan reconciliation (H1)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._register_node(
    p_name     text,
    p_lease_ms bigint
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.clock_now();
    v_id  bigint;
BEGIN
    INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at)
    VALUES (p_name, v_now, v_now, v_now + (p_lease_ms * interval '1 millisecond'))
    RETURNING id INTO v_id;
    RETURN v_id;
END;
$$;

CREATE OR REPLACE FUNCTION varde._unregister_node(
    p_node_id bigint
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now      timestamptz := varde.clock_now();
    v_requeued int := 0;
BEGIN
    UPDATE varde.node
    SET stopped_at = COALESCE(stopped_at, v_now),
        expires_at = LEAST(expires_at, v_now)
    WHERE id = p_node_id;

    UPDATE varde.run_queue
    SET state            = 0,
        node_id          = NULL,
        progress         = NULL,
        progress_message = NULL,
        progress_at      = NULL
    WHERE node_id = p_node_id AND state = 1;
    GET DIAGNOSTICS v_requeued = ROW_COUNT;

    RETURN v_requeued;
END;
$$;

DROP FUNCTION IF EXISTS varde._node_tick(bigint, bigint, bigint[], int[], smallint[], text[]);

CREATE OR REPLACE FUNCTION varde._node_tick(
    p_node_id         bigint,
    p_lease_ms        bigint,
    p_progress_ids    bigint[]   DEFAULT '{}',
    p_progress_claims int[]      DEFAULT '{}',
    p_progress_pcts   smallint[] DEFAULT '{}',
    p_progress_msgs   text[]     DEFAULT '{}'
) RETURNS TABLE(
    alive                boolean,
    server_now           timestamptz,
    cancel_requested_ids bigint[],
    active_task_ids      bigint[],
    active_claims        int[]
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now           timestamptz := varde.clock_now();
    v_alive         boolean;
    v_cancel        bigint[];
    v_active_ids    bigint[];
    v_active_claims int[];
BEGIN
    UPDATE varde.node
    SET heartbeat_at = v_now,
        expires_at   = v_now + (p_lease_ms * interval '1 millisecond')
    WHERE id = p_node_id
      AND stopped_at IS NULL
      AND expires_at > v_now;

    v_alive := FOUND;
    IF NOT v_alive THEN
        RETURN QUERY SELECT false, v_now, '{}'::bigint[], '{}'::bigint[], '{}'::int[];
        RETURN;
    END IF;

    IF p_progress_ids IS NOT NULL AND array_length(p_progress_ids, 1) > 0 THEN
        UPDATE varde.run_queue q
        SET progress         = u.pct,
            progress_message = u.msg,
            progress_at      = v_now
        FROM unnest(p_progress_ids, p_progress_claims, p_progress_pcts, p_progress_msgs)
             AS u(id, claims, pct, msg)
        WHERE q.task_id = u.id
          AND q.claims  = u.claims
          AND q.node_id = p_node_id
          AND q.state   = 1;
    END IF;

    SELECT
        COALESCE(array_agg(q.task_id) FILTER (WHERE q.cancel_requested_at IS NOT NULL), '{}'::bigint[]),
        COALESCE(array_agg(q.task_id), '{}'::bigint[]),
        COALESCE(array_agg(q.claims), '{}'::int[])
    INTO v_cancel, v_active_ids, v_active_claims
    FROM varde.run_queue q
    WHERE q.node_id = p_node_id
      AND q.state = 1;

    RETURN QUERY SELECT true, v_now, v_cancel, v_active_ids, v_active_claims;
END;
$$;

-- Requeues orphaned active tasks owned by this live node that are no longer tracked in local memory (H1).
CREATE OR REPLACE FUNCTION varde._requeue_orphans(
    p_node_id  bigint,
    p_task_ids bigint[],
    p_claims   int[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_cnt int;
BEGIN
    UPDATE varde.run_queue q
    SET state            = 0,
        node_id          = NULL,
        lease_requeues   = q.lease_requeues + 1,
        progress         = NULL,
        progress_message = NULL,
        progress_at      = NULL
    FROM unnest(p_task_ids, p_claims) AS u(id, claims)
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = p_node_id
      AND q.state   = 1;

    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt;
END;
$$;

-- ---------------------------------------------------------------------------
-- Push batch: 100% lock-free APPEND + atomic never-claimed COALESCE + dedup
-- status: 0=enqueued, 1=coalesced, 2=deduplicated
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde._push_batch(smallint, text[], text[], bytea[], jsonb[], jsonb[], boolean[], smallint[], text[], text[], timestamptz[], timestamptz[]);

CREATE OR REPLACE FUNCTION varde._push_batch(
    p_topic_id      smallint,
    p_identifiers   text[],
    p_content_types text[],
    p_payloads      bytea[],
    p_headers       jsonb[],
    p_system_metas  jsonb[],
    p_coalescable   boolean[],
    p_priorities    smallint[],
    p_group_keys    text[],
    p_dedup_keys    text[],
    p_run_ats       timestamptz[],
    p_expires_ats   timestamptz[],
    p_parent_ids    bigint[] DEFAULT NULL,
    p_root_ids      bigint[] DEFAULT NULL
) RETURNS TABLE(
    idx     int,
    task_id bigint,
    status  smallint
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now          timestamptz := varde.tx_now();
    v_len          int := COALESCE(array_length(p_identifiers, 1), 0);
    v_i            int;
    v_new_id       bigint;
    v_res_id       bigint;
    v_res_created  timestamptz;
    v_run_at       timestamptz;
    v_state        smallint;
    v_shard        smallint;
    v_is_singular  boolean;
    v_all_simple   boolean := true;
    v_parent_id    bigint;
    v_root_id      bigint;
BEGIN
    IF v_len = 0 THEN
        RETURN;
    END IF;

    SELECT (t.ordering = 1) INTO v_is_singular FROM varde.topic t WHERE t.id = p_topic_id;
    v_is_singular := COALESCE(v_is_singular, false);

    FOR v_i IN 1..v_len LOOP
        IF COALESCE(p_coalescable[v_i], false) OR p_dedup_keys[v_i] IS NOT NULL THEN
            v_all_simple := false;
            EXIT;
        END IF;
    END LOOP;

    IF v_all_simple THEN
        RETURN QUERY
        WITH items AS MATERIALIZED (
            SELECT
                u.ord::int                                    AS idx,
                nextval('varde.task_id_seq')                  AS id,
                v_now                                         AS created_at,
                u.ident                                       AS identifier,
                CASE WHEN v_is_singular THEN (hashtext(u.ident) & 63)::smallint ELSE NULL END AS lane_shard,
                COALESCE(u.ctype, 'bin')                      AS content_type,
                u.payload                                     AS payload,
                COALESCE(u.hdrs, '{}'::jsonb)                 AS headers,
                COALESCE(u.smeta, '{}'::jsonb)                AS system_meta,
                p_parent_ids[u.ord]                           AS parent_id,
                p_root_ids[u.ord]                             AS root_id,
                COALESCE(u.prio, 0::smallint)                 AS priority,
                u.gkey                                        AS group_key,
                COALESCE(u.rat, v_now)                        AS run_at,
                u.eat                                         AS expires_at
            FROM unnest(
                p_identifiers, p_content_types, p_payloads, p_headers,
                p_system_metas, p_priorities, p_group_keys, p_run_ats, p_expires_ats
            ) WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, gkey, rat, eat, ord)
        ),
        ins_body AS (
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            )
            SELECT id, created_at, p_topic_id, identifier, content_type, payload, headers, system_meta,
                   parent_id, root_id
            FROM items
            RETURNING id
        ),
        ins_queue AS (
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier, group_key,
                dedup_key, coalescable, state, priority, run_at, expires_at
            )
            SELECT
                id, created_at, p_topic_id, lane_shard, identifier, group_key,
                NULL, false,
                CASE WHEN run_at <= v_now THEN 0::smallint ELSE 2::smallint END,
                priority, run_at, expires_at
            FROM items
            RETURNING task_id
        )
        SELECT items.idx, items.id, 0::smallint
        FROM items
        ORDER BY items.idx;
        RETURN;
    END IF;

    FOR v_i IN 1..v_len LOOP
        v_run_at    := COALESCE(p_run_ats[v_i], v_now);
        v_state     := CASE WHEN v_run_at <= v_now THEN 0 ELSE 2 END;
        v_shard     := CASE WHEN v_is_singular THEN (hashtext(p_identifiers[v_i]) & 63)::smallint ELSE NULL END;
        v_parent_id := CASE WHEN p_parent_ids IS NOT NULL THEN p_parent_ids[v_i] ELSE NULL END;
        v_root_id   := CASE WHEN p_root_ids IS NOT NULL THEN p_root_ids[v_i] ELSE NULL END;

        IF p_dedup_keys[v_i] IS NOT NULL THEN
            v_new_id := nextval('varde.task_id_seq');
            v_res_id := NULL;
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier, group_key,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (
                v_new_id, v_now, p_topic_id, v_shard, p_identifiers[v_i], p_group_keys[v_i],
                p_dedup_keys[v_i], false, v_state, COALESCE(p_priorities[v_i], 0), v_run_at, p_expires_ats[v_i]
            )
            ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
            RETURNING varde.run_queue.task_id INTO v_res_id;

            IF v_res_id IS NULL THEN
                SELECT q.task_id INTO v_res_id
                FROM varde.run_queue q
                WHERE q.topic_id = p_topic_id AND q.dedup_key = p_dedup_keys[v_i];
                RETURN QUERY SELECT v_i, COALESCE(v_res_id, 0::bigint), 2::smallint;
            ELSE
                INSERT INTO varde.task_body (
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                    parent_id, root_id
                ) VALUES (
                    v_res_id, v_now, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                    p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb),
                    v_parent_id, v_root_id
                );
                RETURN QUERY SELECT v_i, v_res_id, 0::smallint;
            END IF;

        ELSIF COALESCE(p_coalescable[v_i], false) THEN
            v_new_id := nextval('varde.task_id_seq');
            INSERT INTO varde.run_queue AS q (
                task_id, created_at, topic_id, lane_shard, identifier, group_key,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (
                v_new_id, v_now, p_topic_id, v_shard, p_identifiers[v_i], p_group_keys[v_i],
                NULL, true, v_state, COALESCE(p_priorities[v_i], 0), v_run_at, p_expires_ats[v_i]
            )
            ON CONFLICT (topic_id, identifier) WHERE coalescable AND claims = 0 AND state IN (0, 2)
            DO UPDATE SET
                priority   = GREATEST(q.priority, EXCLUDED.priority),
                run_at     = LEAST(q.run_at, EXCLUDED.run_at),
                state      = CASE WHEN LEAST(q.run_at, EXCLUDED.run_at) <= v_now THEN 0 ELSE 2 END,
                expires_at = EXCLUDED.expires_at,
                group_key  = COALESCE(EXCLUDED.group_key, q.group_key)
            RETURNING q.task_id, q.created_at INTO v_res_id, v_res_created;

            IF v_res_id = v_new_id THEN
                INSERT INTO varde.task_body (
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                    parent_id, root_id
                ) VALUES (
                    v_res_id, v_res_created, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                    p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb),
                    v_parent_id, v_root_id
                );
                RETURN QUERY SELECT v_i, v_res_id, 0::smallint;
            ELSE
                UPDATE varde.task_body
                SET content_type = COALESCE(p_content_types[v_i], 'bin'),
                    payload      = p_payloads[v_i],
                    headers      = COALESCE(p_headers[v_i], '{}'::jsonb),
                    system_meta  = COALESCE(p_system_metas[v_i], '{}'::jsonb),
                    parent_id    = COALESCE(v_parent_id, parent_id),
                    root_id      = COALESCE(v_root_id, root_id)
                WHERE created_at = v_res_created AND id = v_res_id;
                RETURN QUERY SELECT v_i, v_res_id, 1::smallint;
            END IF;

        ELSE
            v_new_id := nextval('varde.task_id_seq');
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            ) VALUES (
                v_new_id, v_now, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb),
                v_parent_id, v_root_id
            );
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier, group_key,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (
                v_new_id, v_now, p_topic_id, v_shard, p_identifiers[v_i], p_group_keys[v_i],
                NULL, false, v_state, COALESCE(p_priorities[v_i], 0), v_run_at, p_expires_ats[v_i]
            );
            RETURN QUERY SELECT v_i, v_new_id, 0::smallint;
        END IF;
    END LOOP;
END;
$$;

-- ---------------------------------------------------------------------------
-- SINGULAR candidates for one shard, in claim order (priority DESC, task_id ASC).
-- A row qualifies only if its key has:
--   * no active task;
--   * no claimed task ahead of it in (priority DESC, task_id ASC) order that is waiting to
--     run again (retry backoff, uncounted retry or Decision.later) -- it keeps its place in
--     line regardless of block_lane_on_dead_letter;
--   * no dead letter, when block_lane_on_dead_letter is set.
-- Read-only: _claim calls it after taking the shard lock and locks the rows it takes.
-- PlanAuditTest mirrors this query; keep the two in step.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._singular_candidates(
    p_topic_id smallint,
    p_shard    smallint,
    p_block_dl boolean,
    p_limit    int
) RETURNS TABLE(
    task_id    bigint,
    created_at timestamptz,
    identifier text,
    group_key  text
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
BEGIN
    RETURN QUERY
    SELECT q.task_id, q.created_at, q.identifier, q.group_key
    FROM varde.run_queue q
    WHERE q.topic_id = p_topic_id
      AND q.lane_shard = p_shard
      AND q.state = 0
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue a
          WHERE a.topic_id = p_topic_id AND a.identifier = q.identifier AND a.state = 1 AND a.lane_shard IS NOT NULL
      )
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue r
          WHERE r.topic_id = p_topic_id
            AND r.identifier = q.identifier
            AND r.state = 2
            AND r.claims > 0
            AND r.lane_shard IS NOT NULL
            AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
      )
      AND (
          NOT p_block_dl
          OR NOT EXISTS (
              SELECT 1 FROM varde.dead_letter d
              WHERE d.topic_id = p_topic_id AND d.identifier = q.identifier
          )
      )
    ORDER BY q.priority DESC, q.task_id ASC
    LIMIT p_limit;
END;
$$;

-- ---------------------------------------------------------------------------
-- Claim batch: 1 RT, node liveness gate (H8), FIFO or 64-way sharded SINGULAR,
-- fair group caps, O(1) cancel-on-claim index (H9), partition-pruned task_body join.
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde._claim(smallint, bigint, int, int);

CREATE OR REPLACE FUNCTION varde._claim(
    p_topic_id    smallint,
    p_node_id     bigint,
    p_limit       int,
    p_start_shard int DEFAULT 0
) RETURNS TABLE(
    task_id      bigint,
    created_at   timestamptz,
    identifier   text,
    group_key    text,
    claims       int,
    failures     int,
    content_type text,
    payload      bytea,
    headers      jsonb,
    system_meta  jsonb,
    parent_id    bigint,
    root_id      bigint
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now           timestamptz := varde.tx_now();
    v_clock         timestamptz := varde.clock_now();
    v_ordering      smallint;
    v_block_dl      boolean;
    v_max_group     int;
    v_paused_at     timestamptz;
    v_picked_ids    bigint[] := '{}';
    v_cand          record;
    v_locked        record;
    v_shard_offset  int;
    v_shard         smallint;
    v_group_active  int;
    v_seen_idents   text[] := '{}';
BEGIN
    IF p_limit <= 0 THEN
        RETURN;
    END IF;

    -- H8: Refuse to claim if this node is stopped or its lease has expired
    IF NOT EXISTS (
        SELECT 1 FROM varde.node n
        WHERE n.id = p_node_id AND n.stopped_at IS NULL AND n.expires_at > v_clock
    ) THEN
        RETURN;
    END IF;

    SELECT t.ordering, t.block_lane_on_dead_letter, t.max_active_per_group, t.paused_at
    INTO v_ordering, v_block_dl, v_max_group, v_paused_at
    FROM varde.topic t
    WHERE t.id = p_topic_id;

    IF NOT FOUND OR v_paused_at IS NOT NULL THEN
        RETURN;
    END IF;

    -- Fast path: FIFO without fair group caps
    IF v_ordering = 0 AND v_max_group = 0 THEN
        -- Uses tiny partial index run_queue_cancel_ready_idx (H9)
        WITH cancelled AS (
            DELETE FROM varde.run_queue q
            WHERE q.task_id IN (
                SELECT q2.task_id
                FROM varde.run_queue q2
                WHERE q2.topic_id = p_topic_id
                  AND q2.state = 0
                  AND q2.cancel_requested_at IS NOT NULL
                ORDER BY q2.priority DESC, q2.task_id ASC
                LIMIT p_limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
        )
        INSERT INTO varde.task_outcome (
            task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
        )
        SELECT c.task_id, c.created_at, v_now, c.topic_id, c.identifier, 2, c.claims, c.failures
        FROM cancelled c;

        RETURN QUERY
        WITH picked AS (
            SELECT q.task_id
            FROM varde.run_queue q
            WHERE q.topic_id = p_topic_id
              AND q.state = 0
              AND q.lane_shard IS NULL
              AND q.cancel_requested_at IS NULL
            ORDER BY q.priority DESC, q.task_id ASC
            LIMIT p_limit
            FOR UPDATE SKIP LOCKED
        ),
        claimed AS (
            UPDATE varde.run_queue q
            SET state            = 1,
                node_id          = p_node_id,
                claims           = q.claims + 1,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            FROM picked p
            WHERE q.task_id = p.task_id
            RETURNING q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures
        )
        SELECT c.task_id, c.created_at, c.identifier, c.group_key, c.claims, c.failures,
               b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id
        FROM claimed c
        JOIN varde.task_body b ON b.created_at = c.created_at AND b.id = c.task_id
        ORDER BY c.task_id ASC;
        RETURN;
    END IF;

    -- General path: FIFO with fair groups, or 64-way sharded SINGULAR
    IF v_ordering = 0 THEN
        -- Exclude currently saturated groups up front (M3), then verify under group try-lock (GroupsCountFirst)
        FOR v_cand IN
            SELECT q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures, q.cancel_requested_at
            FROM varde.run_queue q
            WHERE q.topic_id = p_topic_id
              AND q.state = 0
              AND q.lane_shard IS NULL
              AND (
                  q.group_key IS NULL
                  OR v_max_group = 0
                  OR (
                      SELECT count(*)::int FROM varde.run_queue a
                      WHERE a.topic_id = p_topic_id AND a.group_key = q.group_key AND a.state = 1
                  ) < v_max_group
              )
            ORDER BY q.priority DESC, q.task_id ASC
            LIMIT p_limit * 4
            FOR UPDATE SKIP LOCKED
        LOOP
            EXIT WHEN COALESCE(array_length(v_picked_ids, 1), 0) >= p_limit;

            IF v_cand.cancel_requested_at IS NOT NULL THEN
                DELETE FROM varde.run_queue WHERE varde.run_queue.task_id = v_cand.task_id;
                INSERT INTO varde.task_outcome (
                    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                ) VALUES (
                    v_cand.task_id, v_cand.created_at, v_now, p_topic_id, v_cand.identifier, 2, v_cand.claims, v_cand.failures
                );
                CONTINUE;
            END IF;

            IF v_cand.group_key IS NOT NULL AND v_max_group > 0 THEN
                IF NOT pg_try_advisory_xact_lock(1002, hashtext(p_topic_id::text || ':' || v_cand.group_key)) THEN
                    CONTINUE;
                END IF;
                -- Separate statement after lock for fresh READ COMMITTED snapshot (GroupsCountFirst)
                SELECT count(*)::int INTO v_group_active
                FROM varde.run_queue
                WHERE topic_id = p_topic_id AND group_key = v_cand.group_key AND state = 1;

                IF v_group_active >= v_max_group THEN
                    CONTINUE;
                END IF;
            END IF;

            UPDATE varde.run_queue
            SET state = 1, node_id = p_node_id, claims = varde.run_queue.claims + 1,
                progress = NULL, progress_message = NULL, progress_at = NULL
            WHERE varde.run_queue.task_id = v_cand.task_id;
            v_picked_ids := array_append(v_picked_ids, v_cand.task_id);
        END LOOP;
    ELSE
        -- SINGULAR: 64-way sharded claim try-locks (lock-free push, M9 bitwise shard mask).
        -- Idle topic: nothing ready anywhere, so skip the 64-shard walk entirely.
        IF NOT EXISTS (
            SELECT 1 FROM varde.run_queue q WHERE q.topic_id = p_topic_id AND q.state = 0 AND q.lane_shard IS NOT NULL
        ) THEN
            RETURN;
        END IF;

        FOR v_shard_offset IN 0..63 LOOP
            EXIT WHEN COALESCE(array_length(v_picked_ids, 1), 0) >= p_limit;
            v_shard := (((p_start_shard & 63) + v_shard_offset) & 63)::smallint;

            -- Shard locks are transaction-level and cannot be released early, so skip a shard with
            -- nothing ready (one index probe) instead of locking it. A shard whose ready rows are all
            -- blocked is still locked until this claim commits; running the full eligibility check
            -- before the lock as well rescans the shard and cut SINGULAR drain by ~2.5x in varde-bench.
            PERFORM 1 FROM varde.run_queue q
            WHERE q.topic_id = p_topic_id AND q.lane_shard = v_shard AND q.state = 0
            LIMIT 1;
            IF NOT FOUND THEN
                CONTINUE;
            END IF;

            IF NOT pg_try_advisory_xact_lock(1001, (p_topic_id::int << 8) | v_shard::int) THEN
                CONTINUE;
            END IF;

            -- Separate statement after the lock: a fresh READ COMMITTED snapshot that sees every
            -- claim committed by the previous holder of this shard lock.
            FOR v_cand IN
                SELECT c.task_id, c.created_at, c.identifier, c.group_key
                FROM varde._singular_candidates(
                    p_topic_id, v_shard, v_block_dl,
                    (p_limit - COALESCE(array_length(v_picked_ids, 1), 0)) * 4
                ) c
            LOOP
                EXIT WHEN COALESCE(array_length(v_picked_ids, 1), 0) >= p_limit;

                -- The first candidate seen for a key is its head. Whatever happens to the head
                -- below, no later task for that key may be claimed in this call.
                IF v_cand.identifier = ANY(v_seen_idents) THEN
                    CONTINUE;
                END IF;
                v_seen_idents := array_append(v_seen_idents, v_cand.identifier);

                -- Lock the head itself. If another transaction holds it (an open COALESCE push,
                -- an admin cancel), skip the whole key rather than letting a later task run first.
                SELECT q.created_at, q.claims, q.failures, q.cancel_requested_at
                INTO v_locked
                FROM varde.run_queue q
                WHERE q.task_id = v_cand.task_id AND q.state = 0
                FOR UPDATE SKIP LOCKED;

                IF NOT FOUND THEN
                    CONTINUE;
                END IF;

                IF v_locked.cancel_requested_at IS NOT NULL THEN
                    DELETE FROM varde.run_queue WHERE varde.run_queue.task_id = v_cand.task_id;
                    INSERT INTO varde.task_outcome (
                        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
                    ) VALUES (
                        v_cand.task_id, v_locked.created_at, v_now, p_topic_id, v_cand.identifier, 2,
                        v_locked.claims, v_locked.failures
                    );
                    -- The head is gone, so the key's next task may run in this same claim.
                    v_seen_idents := array_remove(v_seen_idents, v_cand.identifier);
                    CONTINUE;
                END IF;

                IF v_cand.group_key IS NOT NULL AND v_max_group > 0 THEN
                    IF NOT pg_try_advisory_xact_lock(1002, hashtext(p_topic_id::text || ':' || v_cand.group_key)) THEN
                        CONTINUE;
                    END IF;
                    SELECT count(*)::int INTO v_group_active
                    FROM varde.run_queue
                    WHERE topic_id = p_topic_id AND group_key = v_cand.group_key AND state = 1;
                    IF v_group_active >= v_max_group THEN
                        CONTINUE;
                    END IF;
                END IF;

                UPDATE varde.run_queue
                SET state = 1, node_id = p_node_id, claims = varde.run_queue.claims + 1,
                    progress = NULL, progress_message = NULL, progress_at = NULL
                WHERE varde.run_queue.task_id = v_cand.task_id;

                v_picked_ids := array_append(v_picked_ids, v_cand.task_id);
            END LOOP;
        END LOOP;
    END IF;

    IF COALESCE(array_length(v_picked_ids, 1), 0) = 0 THEN
        RETURN;
    END IF;

    RETURN QUERY
    SELECT q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures,
           b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id
    FROM varde.run_queue q
    JOIN varde.task_body b ON b.created_at = q.created_at AND b.id = q.task_id
    WHERE q.task_id = ANY(v_picked_ids)
    ORDER BY q.task_id ASC;
END;
$$;

-- ---------------------------------------------------------------------------
-- Complete batch (fenced by task_id, claims, node_id; deduplicates input L2)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._complete_batch(
    p_node_id  bigint,
    p_task_ids bigint[],
    p_claims   int[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.tx_now();
    v_cnt int;
BEGIN
    WITH uniq AS (
        SELECT DISTINCT u.id, u.claims
        FROM unnest(p_task_ids, p_claims) AS u(id, claims)
    ),
    del AS (
        DELETE FROM varde.run_queue q
        USING uniq u
        WHERE q.task_id = u.id
          AND q.claims  = u.claims
          AND q.node_id = p_node_id
          AND q.state   = 1
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
    )
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, v_now, d.topic_id, d.identifier, 1, d.claims, d.failures
    FROM del d;

    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt;
END;
$$;

-- ---------------------------------------------------------------------------
-- Cooperatively cancel active tasks (M4: Decision.cancelled())
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._cancel_active_batch(
    p_node_id  bigint,
    p_task_ids bigint[],
    p_claims   int[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.tx_now();
    v_cnt int;
BEGIN
    WITH uniq AS (
        SELECT DISTINCT u.id, u.claims
        FROM unnest(p_task_ids, p_claims) AS u(id, claims)
    ),
    del AS (
        DELETE FROM varde.run_queue q
        USING uniq u
        WHERE q.task_id = u.id
          AND q.claims  = u.claims
          AND q.node_id = p_node_id
          AND q.state   = 1
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
    )
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, v_now, d.topic_id, d.identifier, 2, d.claims, d.failures
    FROM del d;

    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt;
END;
$$;

-- ---------------------------------------------------------------------------
-- Finish active tasks without doing their work (Decision.filtered(reason)): outcome 5,
-- reason kept in last_error. Like cancel, a fenced row is skipped rather than raised, since
-- no commit hooks ride on a filtered task.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._filter_batch(
    p_node_id  bigint,
    p_task_ids bigint[],
    p_claims   int[],
    p_reasons  text[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.tx_now();
    v_cnt int;
BEGIN
    WITH uniq AS (
        SELECT DISTINCT ON (u.id) u.id, u.claims, u.reason
        FROM unnest(p_task_ids, p_claims, p_reasons) AS u(id, claims, reason)
        ORDER BY u.id
    ),
    del AS (
        DELETE FROM varde.run_queue q
        USING uniq u
        WHERE q.task_id = u.id
          AND q.claims  = u.claims
          AND q.node_id = p_node_id
          AND q.state   = 1
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, u.reason
    )
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
    )
    SELECT d.task_id, d.created_at, v_now, d.topic_id, d.identifier, 5, d.claims, d.failures, d.reason
    FROM del d;

    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt;
END;
$$;

-- ---------------------------------------------------------------------------
-- Complete and claim next batch in one transaction (E1)
-- Rolls back everything with SQLSTATE 'P0409' if any completion was fenced/stale.
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde._complete_and_claim(bigint, bigint[], int[], smallint, int, int);

CREATE OR REPLACE FUNCTION varde._complete_and_claim(
    p_node_id        bigint,
    p_done_task_ids  bigint[],
    p_done_claims    int[],
    p_topic_id       smallint,
    p_claim_limit    int,
    p_start_shard    int DEFAULT 0
) RETURNS TABLE(
    task_id      bigint,
    created_at   timestamptz,
    identifier   text,
    group_key    text,
    claims       int,
    failures     int,
    content_type text,
    payload      bytea,
    headers      jsonb,
    system_meta  jsonb,
    parent_id    bigint,
    root_id      bigint
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_expected int;
    v_done     int;
BEGIN
    SELECT count(DISTINCT id)::int INTO v_expected FROM unnest(p_done_task_ids) AS id;
    IF v_expected > 0 THEN
        v_done := varde._complete_batch(p_node_id, p_done_task_ids, p_done_claims);
        IF v_done < v_expected THEN
            RAISE EXCEPTION 'Fenced completion: expected %, completed %', v_expected, v_done
                USING ERRCODE = 'P0409';
        END IF;
    END IF;

    RETURN QUERY
    SELECT * FROM varde._claim(p_topic_id, p_node_id, p_claim_limit, p_start_shard);
END;
$$;

-- ---------------------------------------------------------------------------
-- Fail batch (fenced, sorted locking L3, overflow-safe backoff H6/L4, cancel-aware M4)
-- kind: 0=counted retry, 1=uncounted retry, 2=dead_letter immediately
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._fail_batch(
    p_node_id      bigint,
    p_task_ids     bigint[],
    p_claims       int[],
    p_kinds        smallint[],
    p_errors       text[],
    p_retry_in_ms  bigint[]
) RETURNS TABLE(
    task_id    bigint,
    dead       boolean,
    next_run   timestamptz
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now          timestamptz := varde.tx_now();
    v_item         record;
    v_q            record;
    v_t            record;
    v_new_failures int;
    v_first_fail   timestamptz;
    v_is_dead      boolean;
    v_exp          int;
    v_raw_delay    double precision;
    v_delay_ms     bigint;
    v_jitter_mult  double precision;
    v_next_run     timestamptz;
BEGIN
    -- Lock in ascending task_id order to prevent cross-transaction deadlocks (L3)
    FOR v_item IN
        SELECT u.id, u.claims, u.kind, u.err, u.retry_ms
        FROM unnest(p_task_ids, p_claims, p_kinds, p_errors, p_retry_in_ms)
             AS u(id, claims, kind, err, retry_ms)
        ORDER BY u.id ASC
    LOOP
        SELECT q.* INTO v_q
        FROM varde.run_queue q
        WHERE q.task_id = v_item.id
          AND q.claims  = v_item.claims
          AND q.node_id = p_node_id
          AND q.state   = 1
        FOR UPDATE;

        IF NOT FOUND THEN
            CONTINUE;
        END IF;

        -- M4: if cancel was requested while running and handler failed, honor cancellation
        IF v_q.cancel_requested_at IS NOT NULL AND v_item.kind <> 2 THEN
            DELETE FROM varde.run_queue WHERE varde.run_queue.task_id = v_q.task_id;
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
            ) VALUES (
                v_q.task_id, v_q.created_at, v_now, v_q.topic_id, v_q.identifier, 2, v_q.claims, v_q.failures, v_item.err
            );
            RETURN QUERY SELECT v_q.task_id, false, NULL::timestamptz;
            CONTINUE;
        END IF;

        SELECT * INTO v_t FROM varde.topic WHERE id = v_q.topic_id;

        v_new_failures := CASE WHEN v_item.kind = 1 THEN v_q.failures ELSE v_q.failures + 1 END;
        v_first_fail   := CASE WHEN v_item.kind = 1 THEN v_q.first_failed_at ELSE COALESCE(v_q.first_failed_at, v_now) END;
        v_is_dead      := (v_item.kind = 2)
                          OR (v_item.kind = 0 AND (
                              v_new_failures >= v_t.retry_max_attempts
                              OR (v_t.retry_budget_ms IS NOT NULL
                                  AND extract(epoch FROM (v_now - v_first_fail)) * 1000.0 >= v_t.retry_budget_ms)
                          ));

        IF v_is_dead THEN
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, group_key, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error,
                parent_id, root_id
            )
            SELECT
                v_q.task_id, v_q.topic_id, v_q.identifier, v_q.group_key, v_q.claims, v_new_failures,
                v_q.created_at, v_now, b.content_type, b.payload, b.headers, b.system_meta, v_item.err,
                b.parent_id, b.root_id
            FROM varde.task_body b
            WHERE b.created_at = v_q.created_at AND b.id = v_q.task_id;

            DELETE FROM varde.run_queue WHERE varde.run_queue.task_id = v_q.task_id;
            RETURN QUERY SELECT v_q.task_id, true, NULL::timestamptz;
        ELSE
            IF v_item.retry_ms IS NOT NULL THEN
                -- Clamp to 10 years max so interval arithmetic never overflows (L4)
                v_delay_ms := LEAST(315360000000::bigint, GREATEST(0::bigint, v_item.retry_ms));
            ELSIF v_item.kind = 1 AND v_t.retry_initial_ms <= 0 THEN
                -- Uncounted failure on a zero-backoff policy (e.g. RetryPolicy.none().notCounting(...)):
                -- fall back to standard backoff so transient errors never tight-spin at 0ms
                v_exp := LEAST(60, GREATEST(0, v_new_failures));
                v_raw_delay := LEAST(300000.0::double precision, 1000.0 * power(2.0, v_exp));
                v_jitter_mult := 1.0 + ((random() * 2.0 - 1.0) * 0.2);
                v_delay_ms := GREATEST(100::bigint, LEAST(300000::bigint, (v_raw_delay * v_jitter_mult)::bigint));
            ELSE
                -- H6 & L4: compute in log-safe double with clamped exponent, apply jitter, then cap at retry_max_ms
                v_exp := LEAST(60, GREATEST(0, v_new_failures - 1));
                IF v_t.retry_multiplier <= 1.0 THEN
                    v_raw_delay := v_t.retry_initial_ms::double precision;
                ELSIF v_exp > 0 AND (v_exp::double precision * ln(v_t.retry_multiplier)) > 40.0 THEN
                    v_raw_delay := v_t.retry_max_ms::double precision;
                ELSE
                    v_raw_delay := v_t.retry_initial_ms::double precision * power(v_t.retry_multiplier, v_exp);
                END IF;
                v_raw_delay := LEAST(v_t.retry_max_ms::double precision, v_raw_delay);
                IF v_t.retry_jitter > 0 THEN
                    v_jitter_mult := 1.0 + ((random() * 2.0 - 1.0) * v_t.retry_jitter);
                    v_raw_delay := v_raw_delay * v_jitter_mult;
                END IF;
                v_delay_ms := GREATEST(0::bigint, LEAST(v_t.retry_max_ms, v_raw_delay::bigint));
            END IF;

            v_next_run := v_now + (v_delay_ms * interval '1 millisecond');

            UPDATE varde.run_queue
            SET state               = CASE WHEN v_delay_ms = 0 THEN 0 ELSE 2 END,
                node_id             = NULL,
                failures            = v_new_failures,
                first_failed_at     = v_first_fail,
                run_at              = v_next_run,
                cancel_requested_at = NULL,
                progress            = NULL,
                progress_message    = NULL,
                progress_at         = NULL
            WHERE varde.run_queue.task_id = v_q.task_id;

            RETURN QUERY SELECT v_q.task_id, false, v_next_run;
        END IF;
    END LOOP;
END;
$$;

-- ---------------------------------------------------------------------------
-- Reschedule active tasks for later (fenced)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._later_batch(
    p_node_id   bigint,
    p_task_ids  bigint[],
    p_claims    int[],
    p_run_ats   timestamptz[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.tx_now();
    v_cnt int;
BEGIN
    UPDATE varde.run_queue q
    SET state               = CASE WHEN u.run_at <= v_now THEN 0 ELSE 2 END,
        node_id             = NULL,
        run_at              = u.run_at,
        cancel_requested_at = NULL,
        progress            = NULL,
        progress_message    = NULL,
        progress_at         = NULL
    FROM unnest(p_task_ids, p_claims, p_run_ats) AS u(id, claims, run_at)
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = p_node_id
      AND q.state   = 1;

    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt;
END;
$$;

-- ---------------------------------------------------------------------------
-- Event-driven housekeeper: promote due tasks, expire TTL, fenced dead-node requeue (M5 LEFT JOIN
-- + crash-loop guard + H5 mark expired nodes stopped), and return next_wake_at. Also returns the
-- server clock (so the caller can compute its sleep without a second round trip) and the topics
-- that gained ready tasks (so the caller can wake their workers on every node).
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde._promote_and_expire(int);

CREATE OR REPLACE FUNCTION varde._promote_and_expire(
    p_limit int DEFAULT 500
) RETURNS TABLE(
    promoted      int,
    expired_ttl   int,
    requeued      int,
    next_wake_at  timestamptz,
    server_now    timestamptz,
    topic_ids     smallint[]
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now         timestamptz := varde.tx_now();
    v_clock       timestamptz := varde.clock_now();
    v_promoted    int := 0;
    v_expired_ttl int := 0;
    v_requeued    int := 0;
    v_dead_ids    bigint[];
    v_dead_claims int[];
    v_crash_ids   bigint[];
    v_crash_claims int[];
    v_next_sched  timestamptz;
    v_next_ttl    timestamptz;
    v_next_node   timestamptz;
    v_promoted_topics smallint[] := '{}';
    v_expired_topics  smallint[] := '{}';
    v_requeued_topics smallint[] := '{}';
    v_crash_topics    smallint[] := '{}';
    v_repaired_topics smallint[] := '{}';
BEGIN
    -- 1) Promote due scheduled tasks (also normalizes lane_shard in case topic ordering changed)
    WITH due AS (
        SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.state = 2 AND q.run_at <= v_now
        ORDER BY q.run_at ASC
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    ),
    upd AS (
        UPDATE varde.run_queue q
        SET state      = 0,
            lane_shard = CASE WHEN t.ordering = 1 THEN (hashtext(q.identifier) & 63)::smallint ELSE NULL END
        FROM due, varde.topic t
        WHERE q.task_id = due.task_id
          AND t.id = q.topic_id
        RETURNING q.topic_id AS tid
    )
    SELECT count(*)::int, COALESCE(array_agg(DISTINCT upd.tid), '{}')
    INTO v_promoted, v_promoted_topics
    FROM upd;

    -- 2) Expire TTL-exceeded waiting tasks (expiring a waiting retry can unblock a SINGULAR key)
    WITH exp AS (
        DELETE FROM varde.run_queue q
        WHERE q.task_id IN (
            SELECT q2.task_id
            FROM varde.run_queue q2
            WHERE q2.state IN (0, 2)
              AND q2.expires_at IS NOT NULL
              AND q2.expires_at <= v_now
            ORDER BY q2.expires_at ASC
            LIMIT p_limit
            FOR UPDATE SKIP LOCKED
        )
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
    ),
    ins AS (
        INSERT INTO varde.task_outcome (
            task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
        )
        SELECT e.task_id, e.created_at, v_now, e.topic_id, e.identifier, 3, e.claims, e.failures
        FROM exp e
        RETURNING task_outcome.topic_id AS tid
    )
    SELECT count(*)::int, COALESCE(array_agg(DISTINCT ins.tid), '{}')
    INTO v_expired_ttl, v_expired_topics
    FROM ins;

    -- 3) Two-phase fenced requeue of dead/missing nodes' active tasks (ClaimRequeueUnfenced + M5 LEFT JOIN + crash-loop cap)
    SELECT
        array_agg(s.task_id) FILTER (WHERE NOT s.crash_loop),
        array_agg(s.claims)  FILTER (WHERE NOT s.crash_loop),
        array_agg(s.task_id) FILTER (WHERE s.crash_loop),
        array_agg(s.claims)  FILTER (WHERE s.crash_loop)
    INTO v_dead_ids, v_dead_claims, v_crash_ids, v_crash_claims
    FROM (
        SELECT
            q.task_id,
            q.claims,
            (q.lease_requeues >= GREATEST(5, t.retry_max_attempts)) AS crash_loop
        FROM varde.run_queue q
        JOIN varde.topic t ON t.id = q.topic_id
        LEFT JOIN varde.node n ON n.id = q.node_id
        WHERE q.state = 1
          AND (n.id IS NULL OR n.stopped_at IS NOT NULL OR n.expires_at <= v_clock)
        LIMIT p_limit
    ) s;

    IF v_dead_ids IS NOT NULL AND array_length(v_dead_ids, 1) > 0 THEN
        WITH upd AS (
            UPDATE varde.run_queue q
            SET state            = 0,
                node_id          = NULL,
                lease_requeues   = q.lease_requeues + 1,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            FROM unnest(v_dead_ids, v_dead_claims) AS u(id, claims)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.state   = 1
            RETURNING q.topic_id AS tid
        )
        SELECT count(*)::int, COALESCE(array_agg(DISTINCT upd.tid), '{}')
        INTO v_requeued, v_requeued_topics
        FROM upd;
    END IF;

    -- Dead-letter tasks stuck in repeated JVM crash loops (M5; can unblock a SINGULAR key or group slot)
    IF v_crash_ids IS NOT NULL AND array_length(v_crash_ids, 1) > 0 THEN
        WITH dead AS (
            DELETE FROM varde.run_queue q
            USING unnest(v_crash_ids, v_crash_claims) AS u(id, claims)
            WHERE q.task_id = u.id AND q.claims = u.claims AND q.state = 1
            RETURNING q.*
        ),
        ins AS (
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, group_key, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error
            )
            SELECT
                d.task_id, d.topic_id, d.identifier, d.group_key, d.claims, d.failures,
                d.created_at, v_now, b.content_type, b.payload, b.headers, b.system_meta,
                'Exceeded maximum claim limit (suspected crash loop)'
            FROM dead d
            JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
            RETURNING dead_letter.topic_id AS tid
        )
        SELECT COALESCE(array_agg(DISTINCT ins.tid), '{}')
        INTO v_crash_topics
        FROM ins;
    END IF;

    -- H5: Mark expired nodes with zero remaining active tasks as stopped so next_wake_at never spins at 40 Hz
    UPDATE varde.node n
    SET stopped_at = v_clock
    WHERE n.stopped_at IS NULL
      AND n.expires_at <= v_clock
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
      );

    -- Reconcile any ready row whose lane_shard drifted from its topic's ordering (e.g. a push racing an ordering switch)
    WITH misaligned_singular AS (
        SELECT q.task_id
        FROM varde.topic t
        JOIN varde.run_queue q ON q.topic_id = t.id AND q.state = 0 AND q.lane_shard IS NULL
        WHERE t.ordering = 1
        LIMIT p_limit
        FOR UPDATE OF q SKIP LOCKED
    ),
    misaligned_fifo AS (
        SELECT q.task_id
        FROM varde.topic t
        JOIN varde.run_queue q ON q.topic_id = t.id AND q.state = 0 AND q.lane_shard IS NOT NULL
        WHERE t.ordering = 0
        LIMIT p_limit
        FOR UPDATE OF q SKIP LOCKED
    ),
    repaired_singular AS (
        UPDATE varde.run_queue q
        SET lane_shard = (hashtext(q.identifier) & 63)::smallint
        FROM misaligned_singular m
        WHERE q.task_id = m.task_id
        RETURNING q.topic_id AS tid
    ),
    repaired_fifo AS (
        UPDATE varde.run_queue q
        SET lane_shard = NULL
        FROM misaligned_fifo m
        WHERE q.task_id = m.task_id
        RETURNING q.topic_id AS tid
    )
    SELECT COALESCE(array_agg(DISTINCT u.tid), '{}')
    INTO v_repaired_topics
    FROM (
        SELECT tid FROM repaired_singular
        UNION ALL
        SELECT tid FROM repaired_fifo
    ) u;

    -- 4) Compute next wake-up timestamp (H5: only future node expirations)
    SELECT min(q.run_at) INTO v_next_sched FROM varde.run_queue q WHERE q.state = 2;
    SELECT min(q.expires_at) INTO v_next_ttl FROM varde.run_queue q WHERE q.state IN (0, 2) AND q.expires_at IS NOT NULL;
    SELECT min(n.expires_at) INTO v_next_node FROM varde.node n WHERE n.stopped_at IS NULL AND n.expires_at > v_clock;

    RETURN QUERY SELECT v_promoted, v_expired_ttl, v_requeued, LEAST(v_next_sched, v_next_ttl, v_next_node),
        varde.clock_now(),
        ARRAY(
            SELECT DISTINCT t
            FROM unnest(v_promoted_topics || v_expired_topics || v_requeued_topics || v_crash_topics || v_repaired_topics) AS t
            ORDER BY t
        );
END;
$$;

-- ---------------------------------------------------------------------------
-- Admin operations: cancel, revive dead letter, replay completed outcome
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde._cancel_tasks(bigint[]);

-- Ready/scheduled tasks finish as CANCELLED (which can free a SINGULAR key); active tasks get a
-- cancel request their node picks up on its next heartbeat. One (topic_id, affected) row per topic.
CREATE OR REPLACE FUNCTION varde._cancel_tasks(
    p_task_ids bigint[]
) RETURNS TABLE(topic_id smallint, affected int)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz := varde.tx_now();
BEGIN
    RETURN QUERY
    WITH del AS (
        DELETE FROM varde.run_queue q
        WHERE q.task_id = ANY(p_task_ids) AND q.state IN (0, 2)
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
    ),
    ins AS (
        INSERT INTO varde.task_outcome (
            task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
        )
        SELECT d.task_id, d.created_at, v_now, d.topic_id, d.identifier, 2, d.claims, d.failures
        FROM del d
        RETURNING task_outcome.topic_id AS tid
    ),
    marked AS (
        UPDATE varde.run_queue q
        SET cancel_requested_at = COALESCE(q.cancel_requested_at, v_now)
        WHERE q.task_id = ANY(p_task_ids) AND q.state = 1
        RETURNING q.topic_id AS tid
    )
    SELECT u.tid, count(*)::int
    FROM (SELECT ins.tid FROM ins UNION ALL SELECT marked.tid FROM marked) u
    GROUP BY u.tid;
END;
$$;

-- Admin mutations return one (topic_id, affected) row per touched topic so the caller can wake
-- workers on every node through NOTIFY, not just its own.
DROP FUNCTION IF EXISTS varde._revive_dead_letters(bigint[]);

CREATE OR REPLACE FUNCTION varde._revive_dead_letters(
    p_task_ids bigint[]
) RETURNS TABLE(topic_id smallint, affected int)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now    timestamptz := varde.tx_now();
    v_rec    record;
    v_new_id bigint;
    v_topics smallint[] := '{}';
    v_counts int[] := '{}';
    v_idx    int;
BEGIN
    FOR v_rec IN
        WITH del AS (
            DELETE FROM varde.dead_letter d
            WHERE d.task_id = ANY(p_task_ids)
            RETURNING *
        )
        SELECT del.*, COALESCE(t.ordering, 0::smallint) AS ordering
        FROM del
        LEFT JOIN varde.topic t ON t.id = del.topic_id
        ORDER BY del.task_id ASC
    LOOP
        v_new_id := nextval('varde.task_id_seq');
        INSERT INTO varde.task_body (
            id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
            parent_id, root_id
        ) VALUES (
            v_new_id, v_now, v_rec.topic_id, v_rec.identifier,
            v_rec.content_type, v_rec.payload, v_rec.headers,
            v_rec.system_meta || jsonb_build_object('revived_from', v_rec.task_id),
            v_rec.parent_id, v_rec.root_id
        );
        -- Elevated priority (1) so revived dead letters run ahead of tasks queued behind them (M2)
        INSERT INTO varde.run_queue (
            task_id, created_at, topic_id, lane_shard, identifier, group_key,
            dedup_key, coalescable, state, priority, run_at
        ) VALUES (
            v_new_id, v_now, v_rec.topic_id,
            CASE WHEN v_rec.ordering = 1 THEN (hashtext(v_rec.identifier) & 63)::smallint ELSE NULL END,
            v_rec.identifier, v_rec.group_key, NULL, false, 0, 1, v_now
        );
        v_idx := array_position(v_topics, v_rec.topic_id);
        IF v_idx IS NULL THEN
            v_topics := v_topics || v_rec.topic_id;
            v_counts := v_counts || 1;
        ELSE
            v_counts[v_idx] := v_counts[v_idx] + 1;
        END IF;
    END LOOP;
    RETURN QUERY SELECT t.tid, t.cnt FROM unnest(v_topics, v_counts) AS t(tid, cnt);
END;
$$;

-- A discard deletes the dead letter's self-contained payload copy and keeps only an outcome row.
-- Replaying that outcome needs the original task_body partition, which may already have been
-- dropped by retention, so a discarded task is not guaranteed to be replayable.
DROP FUNCTION IF EXISTS varde._discard_dead_letters(bigint[]);

CREATE OR REPLACE FUNCTION varde._discard_dead_letters(
    p_task_ids bigint[]
) RETURNS TABLE(topic_id smallint, affected int)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz := varde.tx_now();
BEGIN
    RETURN QUERY
    WITH del AS (
        DELETE FROM varde.dead_letter d
        WHERE d.task_id = ANY(p_task_ids)
        RETURNING d.task_id, d.created_at, d.topic_id, d.identifier, d.claims, d.failures, d.last_error
    ),
    ins AS (
        INSERT INTO varde.task_outcome (
            task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error
        )
        SELECT del.task_id, del.created_at, v_now, del.topic_id, del.identifier, 4,
               del.claims, del.failures, del.last_error
        FROM del
        RETURNING task_outcome.topic_id AS tid
    )
    SELECT ins.tid, count(*)::int FROM ins GROUP BY ins.tid;
END;
$$;

DROP FUNCTION IF EXISTS varde._run_now(bigint[]);

CREATE OR REPLACE FUNCTION varde._run_now(
    p_task_ids bigint[]
) RETURNS TABLE(topic_id smallint, affected int)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz := varde.tx_now();
BEGIN
    RETURN QUERY
    WITH upd AS (
        UPDATE varde.run_queue q
        SET state  = 0,
            run_at = v_now
        WHERE q.task_id = ANY(p_task_ids)
          AND q.state = 2
        RETURNING q.topic_id AS tid
    )
    SELECT upd.tid, count(*)::int FROM upd GROUP BY upd.tid;
END;
$$;

CREATE OR REPLACE FUNCTION varde._revive_dead_letter_with_payload(
    p_topic_id     smallint,
    p_task_id      bigint,
    p_content_type text,
    p_payload      bytea
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now    timestamptz := varde.tx_now();
    v_rec    record;
    v_new_id bigint;
    v_shard  smallint;
BEGIN
    DELETE FROM varde.dead_letter d
    WHERE d.task_id = p_task_id
      AND d.topic_id = p_topic_id
    RETURNING * INTO v_rec;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    SELECT CASE WHEN t.ordering = 1 THEN (hashtext(v_rec.identifier) & 63)::smallint ELSE NULL END
    INTO v_shard
    FROM varde.topic t
    WHERE t.id = v_rec.topic_id;

    v_new_id := nextval('varde.task_id_seq');
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id, v_rec.identifier,
        COALESCE(p_content_type, v_rec.content_type), p_payload, v_rec.headers,
        v_rec.system_meta || jsonb_build_object('revived_from', v_rec.task_id, 'payload_edited', true),
        v_rec.parent_id, v_rec.root_id
    );
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier, group_key,
        dedup_key, coalescable, state, priority, run_at
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id, v_shard,
        v_rec.identifier, v_rec.group_key, NULL, false, 0, 1, v_now
    );

    RETURN v_new_id;
END;
$$;

CREATE OR REPLACE FUNCTION varde._pause_topic(
    p_topic_id smallint
) RETURNS boolean
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_cnt int := 0;
BEGIN
    UPDATE varde.topic
    SET paused_at = varde.tx_now()
    WHERE id = p_topic_id AND paused_at IS NULL;
    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt > 0;
END;
$$;

CREATE OR REPLACE FUNCTION varde._resume_topic(
    p_topic_id smallint
) RETURNS boolean
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_cnt int := 0;
BEGIN
    UPDATE varde.topic
    SET paused_at = NULL
    WHERE id = p_topic_id AND paused_at IS NOT NULL;
    GET DIAGNOSTICS v_cnt = ROW_COUNT;
    RETURN v_cnt > 0;
END;
$$;

DROP FUNCTION IF EXISTS varde._replay_outcome(bigint, timestamptz);

-- Returns the new task id and its topic (no row when the outcome or its task_body is gone).
CREATE OR REPLACE FUNCTION varde._replay_outcome(
    p_task_id      bigint,
    p_completed_at timestamptz
) RETURNS TABLE(task_id bigint, topic_id smallint)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now    timestamptz := varde.tx_now();
    v_rec    record;
    v_new_id bigint;
BEGIN
    SELECT o.topic_id, o.identifier, b.content_type, b.payload, b.headers, b.system_meta, b.root_id,
           COALESCE(t.ordering, 0::smallint) AS ordering
    INTO v_rec
    FROM varde.task_outcome o
    JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
    LEFT JOIN varde.topic t ON t.id = o.topic_id
    WHERE o.completed_at = p_completed_at AND o.task_id = p_task_id;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    v_new_id := nextval('varde.task_id_seq');
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
        parent_id, root_id
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id, v_rec.identifier,
        v_rec.content_type, v_rec.payload, v_rec.headers,
        v_rec.system_meta || jsonb_build_object('replayed_from', p_task_id),
        p_task_id, COALESCE(v_rec.root_id, p_task_id)
    );
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id,
        CASE WHEN v_rec.ordering = 1 THEN (hashtext(v_rec.identifier) & 63)::smallint ELSE NULL END,
        v_rec.identifier, NULL, false, 0, 0, v_now
    );

    RETURN QUERY SELECT v_new_id, v_rec.topic_id;
END;
$$;

-- ---------------------------------------------------------------------------
-- Retention.
--
-- task_body and task_outcome are split into daily partitions shared by every topic, so whole
-- partitions can only be dropped once the longest-retained topic is done with them (the
-- "horizon" = max(succeeded_retention_days)). Topics configured for less than the horizon are
-- purged row by row by _purge_short_retention; everything else ages out by partition drop.
-- ---------------------------------------------------------------------------

-- Replaces V001's version (same signature). Adds the replay guard: a task_body partition stays
-- while any retained outcome still points into it, i.e. a task created long before it finished.
CREATE OR REPLACE FUNCTION varde.find_expired_partitions(
    p_now             timestamptz DEFAULT varde.tx_now(),
    p_min_retention   int DEFAULT 7
) RETURNS TABLE(
    parent_rel     text,
    partition_rel  text,
    detach_pending boolean
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_retention  int;
    v_cutoff     date;
    v_cutoff_ts  timestamptz;
    v_rec        record;
    v_part_day   date;
    v_day_start  timestamptz;
    v_day_end    timestamptz;
    v_in_use     boolean;
BEGIN
    SELECT GREATEST(p_min_retention, COALESCE(max(succeeded_retention_days), p_min_retention))
    INTO v_retention
    FROM varde.topic;

    v_cutoff    := ((p_now AT TIME ZONE 'UTC')::date - (v_retention + 1));
    v_cutoff_ts := (v_cutoff::timestamp AT TIME ZONE 'UTC');

    FOR v_rec IN
        SELECT c.relname, i.inhdetachpending
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'varde'
          AND p.relname = 'task_outcome'
          AND c.relname ~ '^task_outcome_[0-9]{8}$'
        ORDER BY c.relname
    LOOP
        v_part_day := to_date(substring(v_rec.relname FROM 14 FOR 8), 'YYYYMMDD');
        IF v_rec.inhdetachpending OR v_part_day < v_cutoff THEN
            RETURN QUERY SELECT 'task_outcome'::text, v_rec.relname::text, v_rec.inhdetachpending;
        END IF;
    END LOOP;

    FOR v_rec IN
        SELECT c.relname, i.inhdetachpending
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'varde'
          AND p.relname = 'task_body'
          AND c.relname ~ '^task_body_[0-9]{8}$'
        ORDER BY c.relname
    LOOP
        v_part_day := to_date(substring(v_rec.relname FROM 11 FOR 8), 'YYYYMMDD');
        IF v_rec.inhdetachpending THEN
            RETURN QUERY SELECT 'task_body'::text, v_rec.relname::text, true;
        ELSIF v_part_day < v_cutoff THEN
            v_day_start := (v_part_day::timestamp AT TIME ZONE 'UTC');
            v_day_end   := ((v_part_day + 1)::timestamp AT TIME ZONE 'UTC');
            -- Still queued (e.g. a far-future scheduled task)?
            SELECT EXISTS(
                SELECT 1 FROM varde.run_queue
                WHERE created_at >= v_day_start AND created_at < v_day_end
            ) INTO v_in_use;
            -- Still needed for replay by an outcome inside the retention window?
            -- (partition pruning on completed_at + task_outcome_created_brin)
            IF NOT v_in_use THEN
                SELECT EXISTS(
                    SELECT 1 FROM varde.task_outcome o
                    WHERE o.completed_at >= v_cutoff_ts
                      AND o.created_at >= v_day_start
                      AND o.created_at < v_day_end
                ) INTO v_in_use;
            END IF;
            IF NOT v_in_use THEN
                RETURN QUERY SELECT 'task_body'::text, v_rec.relname::text, false;
            END IF;
        END IF;
    END LOOP;
END;
$$;

-- Deletes outcomes (and their bodies) for topics whose retention is shorter than the partition
-- horizon. Pure DML, so it also runs on DML-only deployments. Bounded by p_limit per topic per
-- call; returns the number of outcomes deleted (call again while it returns a full batch).
CREATE OR REPLACE FUNCTION varde._purge_short_retention(
    p_now   timestamptz DEFAULT varde.tx_now(),
    p_limit int DEFAULT 5000
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_horizon int;
    v_topic   record;
    v_ids     bigint[];
    v_created timestamptz[];
    v_total   int := 0;
BEGIN
    -- One purger at a time across the cluster; others simply skip this round.
    IF NOT pg_try_advisory_xact_lock(1003, 3) THEN
        RETURN 0;
    END IF;

    SELECT max(succeeded_retention_days) INTO v_horizon FROM varde.topic;
    IF v_horizon IS NULL THEN
        RETURN 0;
    END IF;

    FOR v_topic IN
        SELECT t.id, t.succeeded_retention_days AS days
        FROM varde.topic t
        WHERE t.succeeded_retention_days < v_horizon
        ORDER BY t.id
    LOOP
        WITH doomed AS (
            SELECT o.completed_at, o.task_id
            FROM varde.task_outcome o
            WHERE o.topic_id = v_topic.id
              AND o.completed_at < p_now - make_interval(days => v_topic.days)
            ORDER BY o.completed_at
            LIMIT p_limit
        ),
        del AS (
            DELETE FROM varde.task_outcome o
            USING doomed d
            WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
            RETURNING o.task_id, o.created_at
        )
        SELECT array_agg(del.task_id), array_agg(del.created_at)
        INTO v_ids, v_created
        FROM del;

        IF v_ids IS NOT NULL THEN
            -- An outcome row means the task left run_queue, and replay pushes a new body,
            -- so nothing else references these bodies.
            DELETE FROM varde.task_body b
            USING unnest(v_ids, v_created) AS u(id, created_at)
            WHERE b.created_at = u.created_at AND b.id = u.id;
            v_total := v_total + array_length(v_ids, 1);
        END IF;
    END LOOP;

    RETURN v_total;
END;
$$;

-- ---------------------------------------------------------------------------
-- Public thin SQL worker wrappers (zero duplicated rules; M1 non-destructive topic lookup)
-- ---------------------------------------------------------------------------
DROP FUNCTION IF EXISTS varde.push(text, text, bytea, text, jsonb, boolean, smallint, text, text, timestamptz, timestamptz);

CREATE OR REPLACE FUNCTION varde.push(
    p_topic        text,
    p_identifier   text,
    p_payload      bytea,
    p_content_type text DEFAULT 'json',
    p_headers      jsonb DEFAULT '{}'::jsonb,
    p_coalesce     boolean DEFAULT false,
    p_priority     int DEFAULT 0,
    p_group_key    text DEFAULT NULL,
    p_dedup_key    text DEFAULT NULL,
    p_run_at       timestamptz DEFAULT NULL,
    p_expires_at   timestamptz DEFAULT NULL
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_topic_id smallint;
    v_res_id   bigint;
BEGIN
    v_topic_id := varde._get_or_create_topic(p_topic);

    SELECT r.task_id INTO v_res_id
    FROM varde._push_batch(
        v_topic_id,
        ARRAY[p_identifier],
        ARRAY[p_content_type],
        ARRAY[p_payload],
        ARRAY[p_headers],
        ARRAY['{}'::jsonb],
        ARRAY[p_coalesce],
        ARRAY[p_priority::smallint],
        ARRAY[p_group_key],
        ARRAY[p_dedup_key],
        ARRAY[p_run_at],
        ARRAY[p_expires_at]
    ) r;

    RETURN v_res_id;
END;
$$;

DROP FUNCTION IF EXISTS varde.claim(text, bigint, int);

CREATE OR REPLACE FUNCTION varde.claim(
    p_topic    text,
    p_node_id  bigint,
    p_limit    int DEFAULT 1
) RETURNS TABLE(
    task_id      bigint,
    created_at   timestamptz,
    identifier   text,
    group_key    text,
    claims       int,
    failures     int,
    content_type text,
    payload      bytea,
    headers      jsonb,
    system_meta  jsonb,
    parent_id    bigint,
    root_id      bigint
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_topic_id smallint;
BEGIN
    SELECT id INTO v_topic_id FROM varde.topic WHERE name = p_topic;
    IF v_topic_id IS NULL THEN
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM varde._claim(v_topic_id, p_node_id, p_limit, (random() * 64)::int);
END;
$$;

CREATE OR REPLACE FUNCTION varde.complete(
    p_node_id bigint,
    p_task_id bigint,
    p_claims  int
) RETURNS boolean
LANGUAGE plpgsql
VOLATILE
AS $$
BEGIN
    RETURN varde._complete_batch(p_node_id, ARRAY[p_task_id], ARRAY[p_claims]) = 1;
END;
$$;

DROP FUNCTION IF EXISTS varde.fail(bigint, bigint, int, text, boolean, bigint);

CREATE OR REPLACE FUNCTION varde.fail(
    p_node_id     bigint,
    p_task_id     bigint,
    p_claims      int,
    p_error       text,
    p_dead_letter boolean DEFAULT false,
    p_retry_in_ms bigint  DEFAULT NULL
) RETURNS TABLE(
    applied  boolean,
    dead     boolean,
    next_run timestamptz
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_dead     boolean;
    v_next_run timestamptz;
BEGIN
    SELECT r.dead, r.next_run
    INTO v_dead, v_next_run
    FROM varde._fail_batch(
        p_node_id,
        ARRAY[p_task_id],
        ARRAY[p_claims],
        ARRAY[CASE WHEN p_dead_letter THEN 2::smallint ELSE 0::smallint END],
        ARRAY[p_error],
        ARRAY[p_retry_in_ms]
    ) r;

    IF NOT FOUND THEN
        RETURN QUERY SELECT false, false, NULL::timestamptz;
    ELSE
        RETURN QUERY SELECT true, v_dead, v_next_run;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION varde.register_node(
    p_name     text,
    p_lease_ms bigint DEFAULT 30000
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
BEGIN
    RETURN varde._register_node(p_name, p_lease_ms);
END;
$$;

CREATE OR REPLACE FUNCTION varde.unregister_node(
    p_node_id bigint
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
BEGIN
    RETURN varde._unregister_node(p_node_id);
END;
$$;

CREATE OR REPLACE FUNCTION varde.heartbeat(
    p_node_id  bigint,
    p_lease_ms bigint DEFAULT 30000
) RETURNS TABLE(
    alive                boolean,
    server_now           timestamptz,
    cancel_requested_ids bigint[]
)
LANGUAGE plpgsql
VOLATILE
AS $$
BEGIN
    RETURN QUERY
    SELECT t.alive, t.server_now, t.cancel_requested_ids
    FROM varde._node_tick(p_node_id, p_lease_ms, '{}'::bigint[], '{}'::int[], '{}'::smallint[], '{}'::text[]) t;
END;
$$;

-- One housekeeping pass for SQL-only workers: promote due scheduled tasks, expire TTLs, and
-- requeue active tasks of dead nodes. Safe to run alongside JVM nodes (every step uses SKIP LOCKED).
-- Call again at next_wake_at, or right away when a count reached p_limit.
DROP FUNCTION IF EXISTS varde.housekeep(int);

CREATE OR REPLACE FUNCTION varde.housekeep(
    p_limit int DEFAULT 500
) RETURNS TABLE(
    promoted     int,
    expired_ttl  int,
    requeued     int,
    next_wake_at timestamptz,
    server_now   timestamptz
)
LANGUAGE plpgsql
VOLATILE
AS $$
BEGIN
    RETURN QUERY
    SELECT h.promoted, h.expired_ttl, h.requeued, h.next_wake_at, h.server_now
    FROM varde._promote_and_expire(p_limit) h;
END;
$$;

-- ---------------------------------------------------------------------------
-- Human-friendly unified inspection view across run_queue, dead_letter, and task_outcome
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW varde.task_view AS
SELECT tp.name AS topic,
       q.task_id AS id,
       q.identifier,
       CASE q.state
           WHEN 0 THEN 'ready'
           WHEN 1 THEN 'active'
           WHEN 2 THEN 'scheduled'
           ELSE 'unknown'
       END AS state,
       q.claims,
       q.failures,
       q.priority,
       q.group_key,
       q.run_at,
       q.expires_at,
       n.name AS node,
       b.parent_id,
       b.root_id,
       q.created_at,
       NULL::timestamptz AS completed_at,
       b.content_type,
       b.headers,
       NULL::text AS last_error,
       CASE WHEN q.state = 1 THEN q.progress END AS progress,
       CASE WHEN q.state = 1 THEN q.progress_message END AS progress_message,
       CASE WHEN q.state = 1 THEN q.progress_at END AS progress_at,
       q.cancel_requested_at
FROM varde.run_queue q
JOIN varde.topic tp ON tp.id = q.topic_id
JOIN varde.task_body b ON b.created_at = q.created_at AND b.id = q.task_id
LEFT JOIN varde.node n ON n.id = q.node_id
UNION ALL
SELECT tp.name AS topic,
       d.task_id AS id,
       d.identifier,
       'dead_letter' AS state,
       d.claims,
       d.failures,
       NULL::smallint AS priority,
       d.group_key,
       NULL::timestamptz AS run_at,
       NULL::timestamptz AS expires_at,
       NULL::text AS node,
       d.parent_id,
       d.root_id,
       d.created_at,
       d.dead_at AS completed_at,
       d.content_type,
       d.headers,
       d.last_error,
       NULL::smallint AS progress,
       NULL::text AS progress_message,
       NULL::timestamptz AS progress_at,
       NULL::timestamptz AS cancel_requested_at
FROM varde.dead_letter d
JOIN varde.topic tp ON tp.id = d.topic_id
UNION ALL
SELECT tp.name AS topic,
       o.task_id AS id,
       o.identifier,
       CASE o.outcome
           WHEN 1 THEN 'succeeded'
           WHEN 2 THEN 'cancelled'
           WHEN 3 THEN 'expired'
           WHEN 4 THEN 'discarded'
           WHEN 5 THEN 'filtered'
           ELSE 'unknown'
       END AS state,
       o.claims,
       o.failures,
       NULL::smallint AS priority,
       NULL::text AS group_key,
       NULL::timestamptz AS run_at,
       NULL::timestamptz AS expires_at,
       NULL::text AS node,
       NULL::bigint AS parent_id,
       NULL::bigint AS root_id,
       o.created_at,
       o.completed_at,
       NULL::text AS content_type,
       '{}'::jsonb AS headers,
       o.last_error,
       NULL::smallint AS progress,
       NULL::text AS progress_message,
       NULL::timestamptz AS progress_at,
       NULL::timestamptz AS cancel_requested_at
FROM varde.task_outcome o
JOIN varde.topic tp ON tp.id = o.topic_id;

-- ---------------------------------------------------------------------------
-- Transactional table-to-task CDC triggers (append or coalesce, JSON UTF-8 bytea)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde.trigger_name(p_topic text)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_name text := 'varde_' || p_topic;
BEGIN
    IF octet_length(v_name) <= 63 THEN
        RETURN v_name;
    END IF;
    v_name := left(v_name, 50);
    WHILE octet_length(v_name) > 50 LOOP
        v_name := left(v_name, -1);
    END LOOP;
    RETURN v_name || '_' || left(md5(p_topic), 12);
END;
$$;

CREATE OR REPLACE FUNCTION varde.push_row()
RETURNS trigger
LANGUAGE plpgsql
VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_row        jsonb;
    v_identifier text;
    v_coalesce   boolean;
BEGIN
    IF TG_OP = 'DELETE' THEN
        v_row := to_jsonb(OLD);
    ELSE
        v_row := to_jsonb(NEW);
    END IF;
    v_identifier := v_row ->> TG_ARGV[1];
    IF v_identifier IS NULL THEN
        RAISE EXCEPTION 'varde trigger % on %.%: column % is null, and a task needs an identifier',
            TG_NAME, TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_ARGV[1]
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    v_coalesce := (TG_ARGV[2] = 'coalesce');
    PERFORM varde.push(
        p_topic        => TG_ARGV[0],
        p_identifier   => v_identifier,
        p_payload      => convert_to(v_row::text, 'UTF8'),
        p_content_type => 'json',
        p_headers      => jsonb_build_object(
            'varde-table', format('%I.%I', TG_TABLE_SCHEMA, TG_TABLE_NAME),
            'varde-operation', TG_OP
        ),
        p_coalesce     => v_coalesce
    );
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION varde.create_trigger(
    p_table_name regclass,
    p_topic      text,
    p_identifier text DEFAULT NULL,
    p_events     text[] DEFAULT ARRAY['INSERT'],
    p_insertion  text DEFAULT 'append',
    p_condition  text DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_identifier text := p_identifier;
    v_events     text[];
    v_name       text;
BEGIN
    IF p_table_name IS NULL OR p_topic IS NULL OR length(p_topic) NOT BETWEEN 1 AND 200 THEN
        RAISE EXCEPTION 'varde.create_trigger takes a table and a topic of 1 to 200 characters'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_insertion IS NULL OR lower(p_insertion) <> ALL (ARRAY['append', 'coalesce']) THEN
        RAISE EXCEPTION 'insertion must be append or coalesce, not %', COALESCE(p_insertion, 'NULL')
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT array_agg(DISTINCT upper(e) ORDER BY upper(e)) INTO v_events FROM unnest(p_events) AS e;
    IF v_events IS NULL OR NOT v_events <@ ARRAY['DELETE', 'INSERT', 'UPDATE'] THEN
        RAISE EXCEPTION 'events must be one or more of INSERT, UPDATE, DELETE, not %', p_events
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    IF v_identifier IS NULL THEN
        SELECT CASE WHEN count(*) = 1 THEN min(a.attname) END INTO v_identifier
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
        WHERE i.indrelid = p_table_name AND i.indisprimary;
        IF v_identifier IS NULL THEN
            RAISE EXCEPTION '% has no single-column primary key; specify p_identifier', p_table_name
                USING ERRCODE = 'invalid_parameter_value';
        END IF;
    ELSIF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = p_table_name AND a.attname = v_identifier
          AND a.attnum > 0 AND NOT a.attisdropped
    ) THEN
        RAISE EXCEPTION '% has no column %', p_table_name, v_identifier USING ERRCODE = 'undefined_column';
    END IF;

    PERFORM varde._get_or_create_topic(p_topic);
    v_name := varde.trigger_name(p_topic);
    EXECUTE format(
        'CREATE OR REPLACE TRIGGER %I AFTER %s ON %s FOR EACH ROW %s EXECUTE FUNCTION varde.push_row(%L, %L, %L)',
        v_name,
        array_to_string(v_events, ' OR '),
        p_table_name,
        CASE WHEN p_condition IS NULL THEN '' ELSE 'WHEN (' || p_condition || ')' END,
        p_topic,
        v_identifier,
        lower(p_insertion)
    );
    RETURN v_name;
END;
$$;

CREATE OR REPLACE FUNCTION varde.drop_trigger(
    p_table_name regclass,
    p_topic      text
) RETURNS void
LANGUAGE plpgsql
VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %s', varde.trigger_name(p_topic), p_table_name);
END;
$$;

REVOKE ALL ON FUNCTION varde.create_trigger(regclass, text, text, text[], text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION varde.drop_trigger(regclass, text) FROM PUBLIC;
