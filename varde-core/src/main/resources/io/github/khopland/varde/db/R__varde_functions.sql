-- Varde core state machine functions (single source of truth for JVM & SQL workers).
-- INVARIANT: Every state-mutating function MUST be VOLATILE PL/pgSQL (provolatile = 'v'),
-- and any read that must observe post-lock state MUST execute in a separate statement after the lock.

-- ---------------------------------------------------------------------------
-- Topic registration / upsert
-- ---------------------------------------------------------------------------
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
    p_succeeded_retention_days int      DEFAULT 7
) RETURNS smallint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_id smallint;
BEGIN
    INSERT INTO varde.topic (
        name, ordering, block_lane_on_dead_letter, max_active_per_group,
        retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter,
        retry_max_attempts, retry_budget_ms, succeeded_retention_days, created_at
    ) VALUES (
        p_name, p_ordering, p_block_lane_on_dl, p_max_active_per_group,
        p_retry_initial_ms, p_retry_multiplier, p_retry_max_ms, p_retry_jitter,
        p_retry_max_attempts, p_retry_budget_ms, p_succeeded_retention_days, varde.tx_now()
    )
    ON CONFLICT (name) DO UPDATE SET
        ordering                  = EXCLUDED.ordering,
        block_lane_on_dead_letter = EXCLUDED.block_lane_on_dead_letter,
        max_active_per_group      = EXCLUDED.max_active_per_group,
        retry_initial_ms          = EXCLUDED.retry_initial_ms,
        retry_multiplier          = EXCLUDED.retry_multiplier,
        retry_max_ms              = EXCLUDED.retry_max_ms,
        retry_jitter              = EXCLUDED.retry_jitter,
        retry_max_attempts        = EXCLUDED.retry_max_attempts,
        retry_budget_ms           = EXCLUDED.retry_budget_ms,
        succeeded_retention_days  = EXCLUDED.succeeded_retention_days
    RETURNING id INTO v_id;

    RETURN v_id;
END;
$$;

-- ---------------------------------------------------------------------------
-- Node lifecycle & unified 1-RT heartbeat tick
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

CREATE OR REPLACE FUNCTION varde._node_tick(
    p_node_id         bigint,
    p_lease_ms        bigint,
    p_progress_ids    bigint[]   DEFAULT '{}',
    p_progress_claims int[]      DEFAULT '{}',
    p_progress_pcts   smallint[] DEFAULT '{}',
    p_progress_msgs   text[]     DEFAULT '{}'
) RETURNS TABLE(
    alive                  boolean,
    server_now             timestamptz,
    cancel_requested_ids   bigint[]
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now    timestamptz := varde.clock_now();
    v_alive  boolean;
    v_cancel bigint[];
BEGIN
    -- Renew lease only if node has not stopped or already expired
    UPDATE varde.node
    SET heartbeat_at = v_now,
        expires_at   = v_now + (p_lease_ms * interval '1 millisecond')
    WHERE id = p_node_id
      AND stopped_at IS NULL
      AND expires_at > v_now;

    v_alive := FOUND;
    IF NOT v_alive THEN
        RETURN QUERY SELECT false, v_now, '{}'::bigint[];
        RETURN;
    END IF;

    -- Flush batched progress updates fenced by (task_id, claims, node_id)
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

    -- Fetch cancel-requested active tasks for this node
    SELECT COALESCE(array_agg(q.task_id), '{}'::bigint[])
    INTO v_cancel
    FROM varde.run_queue q
    WHERE q.node_id = p_node_id
      AND q.state = 1
      AND q.cancel_requested_at IS NOT NULL;

    RETURN QUERY SELECT true, v_now, v_cancel;
END;
$$;

-- ---------------------------------------------------------------------------
-- Push batch: 100% lock-free APPEND + atomic never-claimed COALESCE + dedup
-- status: 0=enqueued, 1=coalesced, 2=deduplicated
-- ---------------------------------------------------------------------------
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
    p_expires_ats   timestamptz[]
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
    v_all_simple   boolean := true;
BEGIN
    IF v_len = 0 THEN
        RETURN;
    END IF;

    -- Fast path: check if entire batch is plain lock-free APPEND without dedup keys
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
                (abs(hashtext(u.ident)) % 64)::smallint       AS lane_shard,
                COALESCE(u.ctype, 'bin')                      AS content_type,
                u.payload                                     AS payload,
                COALESCE(u.hdrs, '{}'::jsonb)                 AS headers,
                COALESCE(u.smeta, '{}'::jsonb)                AS system_meta,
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
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
            )
            SELECT id, created_at, p_topic_id, identifier, content_type, payload, headers, system_meta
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

    -- General path: supports COALESCE (never-claimed upsert) and dedup_key per item
    FOR v_i IN 1..v_len LOOP
        v_run_at := COALESCE(p_run_ats[v_i], v_now);
        v_state  := CASE WHEN v_run_at <= v_now THEN 0 ELSE 2 END;
        v_shard  := (abs(hashtext(p_identifiers[v_i])) % 64)::smallint;

        IF p_dedup_keys[v_i] IS NOT NULL THEN
            -- Check active deduplication key first; insert with ON CONFLICT DO NOTHING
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
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
                ) VALUES (
                    v_res_id, v_now, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                    p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb)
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
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
                ) VALUES (
                    v_res_id, v_res_created, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                    p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb)
                );
                RETURN QUERY SELECT v_i, v_res_id, 0::smallint;
            ELSE
                -- Coalesced into an existing never-claimed row: update its immutable-once-claimed body
                UPDATE varde.task_body
                SET content_type = COALESCE(p_content_types[v_i], 'bin'),
                    payload      = p_payloads[v_i],
                    headers      = COALESCE(p_headers[v_i], '{}'::jsonb),
                    system_meta  = COALESCE(p_system_metas[v_i], '{}'::jsonb)
                WHERE created_at = v_res_created AND id = v_res_id;
                RETURN QUERY SELECT v_i, v_res_id, 1::smallint;
            END IF;

        ELSE
            v_new_id := nextval('varde.task_id_seq');
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
            ) VALUES (
                v_new_id, v_now, p_topic_id, p_identifiers[v_i], COALESCE(p_content_types[v_i], 'bin'),
                p_payloads[v_i], COALESCE(p_headers[v_i], '{}'::jsonb), COALESCE(p_system_metas[v_i], '{}'::jsonb)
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
-- Claim batch: 1 RT, FIFO or 64-way sharded SINGULAR, fair group caps,
-- cancel-on-claim, partition-pruned join to task_body.
-- ---------------------------------------------------------------------------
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
    system_meta  jsonb
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now           timestamptz := varde.tx_now();
    v_ordering      smallint;
    v_block_dl      boolean;
    v_max_group     int;
    v_picked_ids    bigint[] := '{}';
    v_cand          record;
    v_shard_offset  int;
    v_shard         smallint;
    v_group_active  int;
    v_seen_idents   text[] := '{}';
    v_cancelled     int;
BEGIN
    SELECT t.ordering, t.block_lane_on_dead_letter, t.max_active_per_group
    INTO v_ordering, v_block_dl, v_max_group
    FROM varde.topic t
    WHERE t.id = p_topic_id;

    IF NOT FOUND OR p_limit <= 0 THEN
        RETURN;
    END IF;

    -- Fast path: FIFO without fair group caps
    IF v_ordering = 0 AND v_max_group = 0 THEN
        -- First drain any cancel-requested ready tasks (bounded)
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
               b.content_type, b.payload, b.headers, b.system_meta
        FROM claimed c
        JOIN varde.task_body b ON b.created_at = c.created_at AND b.id = c.task_id
        ORDER BY c.task_id ASC;
        RETURN;
    END IF;

    -- General path: FIFO with fair groups, or 64-way sharded SINGULAR
    IF v_ordering = 0 THEN
        -- FIFO + fair group caps (GroupsCountFirst: lock group BEFORE counting in a separate statement)
        FOR v_cand IN
            SELECT q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures, q.cancel_requested_at
            FROM varde.run_queue q
            WHERE q.topic_id = p_topic_id AND q.state = 0
            ORDER BY q.priority DESC, q.task_id ASC
            LIMIT p_limit * 4
            FOR UPDATE SKIP LOCKED
        LOOP
            EXIT WHEN array_length(v_picked_ids, 1) >= p_limit;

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
                -- Separate statement after lock for fresh READ COMMITTED snapshot (GroupsCountFirst invariant)
                SELECT count(*)::int INTO v_group_active
                FROM varde.run_queue
                WHERE topic_id = p_topic_id AND group_key = v_cand.group_key AND state = 1;

                IF v_group_active >= v_max_group THEN
                    CONTINUE;
                END IF;

                -- Claim immediately so subsequent count in same tx observes it
                UPDATE varde.run_queue
                SET state = 1, node_id = p_node_id, claims = varde.run_queue.claims + 1,
                    progress = NULL, progress_message = NULL, progress_at = NULL
                WHERE varde.run_queue.task_id = v_cand.task_id;
                v_picked_ids := array_append(v_picked_ids, v_cand.task_id);
            ELSE
                UPDATE varde.run_queue
                SET state = 1, node_id = p_node_id, claims = varde.run_queue.claims + 1,
                    progress = NULL, progress_message = NULL, progress_at = NULL
                WHERE varde.run_queue.task_id = v_cand.task_id;
                v_picked_ids := array_append(v_picked_ids, v_cand.task_id);
            END IF;
        END LOOP;
    ELSE
        -- SINGULAR: 64-way sharded claim try-locks (lock-free push!)
        FOR v_shard_offset IN 0..63 LOOP
            EXIT WHEN COALESCE(array_length(v_picked_ids, 1), 0) >= p_limit;
            v_shard := ((abs(p_start_shard) + v_shard_offset) % 64)::smallint;

            IF NOT pg_try_advisory_xact_lock(1001, (p_topic_id::int << 8) | v_shard::int) THEN
                CONTINUE;
            END IF;

            -- Separate statement after shard lock for fresh READ COMMITTED snapshot
            FOR v_cand IN
                SELECT q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures, q.cancel_requested_at
                FROM varde.run_queue q
                WHERE q.topic_id = p_topic_id
                  AND q.lane_shard = v_shard
                  AND q.state = 0
                  AND NOT EXISTS (
                      SELECT 1 FROM varde.run_queue a
                      WHERE a.topic_id = p_topic_id AND a.identifier = q.identifier AND a.state = 1
                  )
                  AND (
                      NOT v_block_dl
                      OR NOT EXISTS (
                          SELECT 1 FROM varde.dead_letter d
                          WHERE d.topic_id = p_topic_id AND d.identifier = q.identifier
                      )
                  )
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT (p_limit - COALESCE(array_length(v_picked_ids, 1), 0)) * 4
                FOR UPDATE SKIP LOCKED
            LOOP
                EXIT WHEN COALESCE(array_length(v_picked_ids, 1), 0) >= p_limit;

                -- At most one task per identifier in this claim batch
                IF v_cand.identifier = ANY(v_seen_idents) THEN
                    CONTINUE;
                END IF;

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

                v_seen_idents := array_append(v_seen_idents, v_cand.identifier);
                v_picked_ids  := array_append(v_picked_ids, v_cand.task_id);
            END LOOP;
        END LOOP;
    END IF;

    IF COALESCE(array_length(v_picked_ids, 1), 0) = 0 THEN
        RETURN;
    END IF;

    RETURN QUERY
    SELECT q.task_id, q.created_at, q.identifier, q.group_key, q.claims, q.failures,
           b.content_type, b.payload, b.headers, b.system_meta
    FROM varde.run_queue q
    JOIN varde.task_body b ON b.created_at = q.created_at AND b.id = q.task_id
    WHERE q.task_id = ANY(v_picked_ids)
    ORDER BY q.task_id ASC;
END;
$$;

-- ---------------------------------------------------------------------------
-- Complete batch (fenced by task_id, claims, node_id)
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
    WITH del AS (
        DELETE FROM varde.run_queue q
        USING unnest(p_task_ids, p_claims) AS u(id, claims)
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
-- Complete and claim next batch in one transaction (E1)
-- Rolls back everything with SQLSTATE 'P0409' if any completion was fenced/stale.
-- ---------------------------------------------------------------------------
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
    system_meta  jsonb
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_expected int := COALESCE(array_length(p_done_task_ids, 1), 0);
    v_done     int;
BEGIN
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
-- Fail batch (fenced): retry with exponential backoff + jitter, or move to dead_letter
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
    v_len          int := COALESCE(array_length(p_task_ids, 1), 0);
    v_i            int;
    v_q            record;
    v_t            record;
    v_new_failures int;
    v_first_fail   timestamptz;
    v_is_dead      boolean;
    v_delay_ms     bigint;
    v_jitter_mult  double precision;
    v_next_run     timestamptz;
BEGIN
    FOR v_i IN 1..v_len LOOP
        SELECT q.* INTO v_q
        FROM varde.run_queue q
        WHERE q.task_id = p_task_ids[v_i]
          AND q.claims  = p_claims[v_i]
          AND q.node_id = p_node_id
          AND q.state   = 1
        FOR UPDATE;

        IF NOT FOUND THEN
            CONTINUE;
        END IF;

        SELECT * INTO v_t FROM varde.topic WHERE id = v_q.topic_id;

        v_new_failures := CASE WHEN p_kinds[v_i] = 1 THEN v_q.failures ELSE v_q.failures + 1 END;
        v_first_fail   := COALESCE(v_q.first_failed_at, v_now);
        v_is_dead      := (p_kinds[v_i] = 2)
                          OR (v_new_failures >= v_t.retry_max_attempts)
                          OR (v_t.retry_budget_ms IS NOT NULL
                              AND extract(epoch FROM (v_now - v_first_fail)) * 1000.0 >= v_t.retry_budget_ms);

        IF v_is_dead THEN
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, group_key, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error
            )
            SELECT
                v_q.task_id, v_q.topic_id, v_q.identifier, v_q.group_key, v_q.claims, v_new_failures,
                v_q.created_at, v_now, b.content_type, b.payload, b.headers, b.system_meta, p_errors[v_i]
            FROM varde.task_body b
            WHERE b.created_at = v_q.created_at AND b.id = v_q.task_id;

            DELETE FROM varde.run_queue WHERE varde.run_queue.task_id = v_q.task_id;
            RETURN QUERY SELECT v_q.task_id, true, NULL::timestamptz;
        ELSE
            IF p_retry_in_ms[v_i] IS NOT NULL THEN
                v_delay_ms := GREATEST(0, p_retry_in_ms[v_i]);
            ELSE
                v_delay_ms := LEAST(
                    v_t.retry_max_ms,
                    (v_t.retry_initial_ms * power(v_t.retry_multiplier, GREATEST(0, v_new_failures - 1)))::bigint
                );
                IF v_t.retry_jitter > 0 THEN
                    v_jitter_mult := 1.0 + ((random() * 2.0 - 1.0) * v_t.retry_jitter);
                    v_delay_ms := GREATEST(0, (v_delay_ms * v_jitter_mult)::bigint);
                END IF;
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
-- Event-driven housekeeper: promote due tasks, expire TTL, fenced dead-node requeue,
-- and return next_wake_at so idle clusters run near-zero QPS.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._promote_and_expire(
    p_limit int DEFAULT 500
) RETURNS TABLE(
    promoted      int,
    expired_ttl   int,
    requeued      int,
    next_wake_at  timestamptz
)
LANGUAGE plpgsql
VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    v_now         timestamptz := varde.tx_now();
    v_promoted    int := 0;
    v_expired_ttl int := 0;
    v_requeued    int := 0;
    v_dead_ids    bigint[];
    v_dead_claims int[];
    v_next_sched  timestamptz;
    v_next_ttl    timestamptz;
    v_next_node   timestamptz;
BEGIN
    -- 1) Promote due scheduled tasks
    WITH due AS (
        SELECT q.task_id
        FROM varde.run_queue q
        WHERE q.state = 2 AND q.run_at <= v_now
        ORDER BY q.run_at ASC
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    )
    UPDATE varde.run_queue q
    SET state = 0
    FROM due
    WHERE q.task_id = due.task_id;
    GET DIAGNOSTICS v_promoted = ROW_COUNT;

    -- 2) Expire TTL-exceeded waiting tasks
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
    )
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT e.task_id, e.created_at, v_now, e.topic_id, e.identifier, 3, e.claims, e.failures
    FROM exp e;
    GET DIAGNOSTICS v_expired_ttl = ROW_COUNT;

    -- 3) Two-phase fenced requeue of dead nodes' active tasks (ClaimRequeueUnfenced invariant:
    --    never relies on ctid; fences every update by (task_id, claims, state = 1)).
    SELECT array_agg(s.task_id), array_agg(s.claims)
    INTO v_dead_ids, v_dead_claims
    FROM (
        SELECT q.task_id, q.claims
        FROM varde.run_queue q
        JOIN varde.node n ON n.id = q.node_id
        WHERE q.state = 1
          AND (n.stopped_at IS NOT NULL OR n.expires_at <= v_now)
        LIMIT p_limit
    ) s;

    IF v_dead_ids IS NOT NULL AND array_length(v_dead_ids, 1) > 0 THEN
        UPDATE varde.run_queue q
        SET state            = 0,
            node_id          = NULL,
            progress         = NULL,
            progress_message = NULL,
            progress_at      = NULL
        FROM unnest(v_dead_ids, v_dead_claims) AS u(id, claims)
        WHERE q.task_id = u.id
          AND q.claims  = u.claims
          AND q.state   = 1;
        GET DIAGNOSTICS v_requeued = ROW_COUNT;
    END IF;

    -- 4) Compute next wake-up timestamp
    SELECT min(q.run_at) INTO v_next_sched FROM varde.run_queue q WHERE q.state = 2;
    SELECT min(q.expires_at) INTO v_next_ttl FROM varde.run_queue q WHERE q.state IN (0, 2) AND q.expires_at IS NOT NULL;
    SELECT min(n.expires_at) INTO v_next_node FROM varde.node n WHERE n.stopped_at IS NULL;

    RETURN QUERY SELECT v_promoted, v_expired_ttl, v_requeued, LEAST(v_next_sched, v_next_ttl, v_next_node);
END;
$$;

-- ---------------------------------------------------------------------------
-- Admin operations: cancel, revive dead letter, replay completed outcome
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde._cancel_tasks(
    p_task_ids bigint[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now      timestamptz := varde.tx_now();
    v_deleted  int := 0;
    v_marked   int := 0;
BEGIN
    -- Waiting tasks are cancelled immediately
    WITH del AS (
        DELETE FROM varde.run_queue q
        WHERE q.task_id = ANY(p_task_ids) AND q.state IN (0, 2)
        RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures
    )
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, v_now, d.topic_id, d.identifier, 2, d.claims, d.failures
    FROM del d;
    GET DIAGNOSTICS v_deleted = ROW_COUNT;

    -- Active tasks receive a cooperative cancel request delivered via _node_tick
    UPDATE varde.run_queue q
    SET cancel_requested_at = COALESCE(q.cancel_requested_at, v_now)
    WHERE q.task_id = ANY(p_task_ids) AND q.state = 1;
    GET DIAGNOSTICS v_marked = ROW_COUNT;

    RETURN v_deleted + v_marked;
END;
$$;

CREATE OR REPLACE FUNCTION varde._revive_dead_letters(
    p_task_ids bigint[]
) RETURNS int
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now timestamptz := varde.tx_now();
    v_rec record;
    v_cnt int := 0;
    v_new_id bigint;
BEGIN
    FOR v_rec IN
        DELETE FROM varde.dead_letter d
        WHERE d.task_id = ANY(p_task_ids)
        RETURNING *
    LOOP
        v_new_id := nextval('varde.task_id_seq');
        INSERT INTO varde.task_body (
            id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
        ) VALUES (
            v_new_id, v_now, v_rec.topic_id, v_rec.identifier,
            v_rec.content_type, v_rec.payload, v_rec.headers,
            v_rec.system_meta || jsonb_build_object('revived_from', v_rec.task_id)
        );
        INSERT INTO varde.run_queue (
            task_id, created_at, topic_id, lane_shard, identifier, group_key,
            dedup_key, coalescable, state, priority, run_at
        ) VALUES (
            v_new_id, v_now, v_rec.topic_id, (abs(hashtext(v_rec.identifier)) % 64)::smallint,
            v_rec.identifier, v_rec.group_key, NULL, false, 0, 0, v_now
        );
        v_cnt := v_cnt + 1;
    END LOOP;
    RETURN v_cnt;
END;
$$;

CREATE OR REPLACE FUNCTION varde._replay_outcome(
    p_task_id      bigint,
    p_completed_at timestamptz
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now    timestamptz := varde.tx_now();
    v_rec    record;
    v_new_id bigint;
BEGIN
    SELECT o.topic_id, o.identifier, b.content_type, b.payload, b.headers, b.system_meta
    INTO v_rec
    FROM varde.task_outcome o
    JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
    WHERE o.completed_at = p_completed_at AND o.task_id = p_task_id;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    v_new_id := nextval('varde.task_id_seq');
    INSERT INTO varde.task_body (
        id, created_at, topic_id, identifier, content_type, payload, headers, system_meta
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id, v_rec.identifier,
        v_rec.content_type, v_rec.payload, v_rec.headers,
        v_rec.system_meta || jsonb_build_object('replayed_from', p_task_id)
    );
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, identifier,
        dedup_key, coalescable, state, priority, run_at
    ) VALUES (
        v_new_id, v_now, v_rec.topic_id, (abs(hashtext(v_rec.identifier)) % 64)::smallint,
        v_rec.identifier, NULL, false, 0, 0, v_now
    );

    RETURN v_new_id;
END;
$$;

-- ---------------------------------------------------------------------------
-- Public thin SQL worker wrappers (zero duplicated rules!)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION varde.push(
    p_topic       text,
    p_identifier  text,
    p_payload     bytea,
    p_content_type text DEFAULT 'json',
    p_headers     jsonb DEFAULT '{}'::jsonb,
    p_coalesce    boolean DEFAULT false,
    p_priority    smallint DEFAULT 0,
    p_group_key   text DEFAULT NULL,
    p_dedup_key   text DEFAULT NULL,
    p_run_at      timestamptz DEFAULT NULL,
    p_expires_at  timestamptz DEFAULT NULL
) RETURNS bigint
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_topic_id smallint;
    v_res_id   bigint;
BEGIN
    SELECT id INTO v_topic_id FROM varde.topic WHERE name = p_topic;
    IF v_topic_id IS NULL THEN
        v_topic_id := varde._ensure_topic(p_topic);
    END IF;

    SELECT r.task_id INTO v_res_id
    FROM varde._push_batch(
        v_topic_id,
        ARRAY[p_identifier],
        ARRAY[p_content_type],
        ARRAY[p_payload],
        ARRAY[p_headers],
        ARRAY['{}'::jsonb],
        ARRAY[p_coalesce],
        ARRAY[p_priority],
        ARRAY[p_group_key],
        ARRAY[p_dedup_key],
        ARRAY[p_run_at],
        ARRAY[p_expires_at]
    ) r;

    RETURN v_res_id;
END;
$$;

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
    system_meta  jsonb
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

CREATE OR REPLACE FUNCTION varde.fail(
    p_node_id     bigint,
    p_task_id     bigint,
    p_claims      int,
    p_error       text,
    p_dead_letter boolean DEFAULT false,
    p_retry_in_ms bigint  DEFAULT NULL
) RETURNS boolean
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_dead boolean;
BEGIN
    SELECT r.dead INTO v_dead
    FROM varde._fail_batch(
        p_node_id,
        ARRAY[p_task_id],
        ARRAY[p_claims],
        ARRAY[CASE WHEN p_dead_letter THEN 2::smallint ELSE 0::smallint END],
        ARRAY[p_error],
        ARRAY[p_retry_in_ms]
    ) r;
    RETURN COALESCE(v_dead, false);
END;
$$;
