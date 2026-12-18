package io.github.khopland.varde.flow;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * SQL for workflow runs: {@code varde.flow_run}, {@code flow_event} and {@code flow_state}. Every statement is
 * rendered for the engine's schema.
 *
 * <p>Fencing: an activation takes a new {@code activation} number when it starts, and every write it makes later
 * first runs {@code UPDATE flow_run ... WHERE id = ? AND activation = ?} in the same transaction. That update locks
 * the run's row, so a newer activation's start waits for the write to commit, and a stale activation updates no row
 * and writes nothing.
 */
final class FlowStore {

    /** Open statuses: the ones {@code flow_run_open_key_uidx} covers. */
    static final String OPEN_STATUSES = "(0, 1, 2, 7, 8)";

    private static final String FIND_CLAIMING_RUN = """
        SELECT id FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ?
           AND (status IN %s OR uniqueness_mode = 0 OR unique_until > ?)
         ORDER BY created_at DESC
         LIMIT 1
        """.formatted(OPEN_STATUSES);

    private static final String INSERT_RUN = """
        INSERT INTO varde.flow_run
            (id, workflow_name, business_key, uniqueness_mode, unique_window_ms, status, workflow_version,
             input_content_type, input_payload, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
        ON CONFLICT DO NOTHING
        """;

    private static final String INSERT_CHILD_RUN = """
        INSERT INTO varde.flow_run
            (id, workflow_name, business_key, uniqueness_mode, unique_window_ms, status, workflow_version,
             parent_run_id, parent_branch_path, parent_seq, on_parent_cancel,
             input_content_type, input_payload, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT DO NOTHING
        """;

    private static final String FIND_RUN = """
        SELECT id, workflow_name, business_key FROM varde.flow_run WHERE id = ?
        """;

    private static final String FIND_RUN_BY_KEY = """
        SELECT id, workflow_name, business_key FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ?
         ORDER BY created_at DESC
         LIMIT 1
        """;

    /** Starts an activation; a stuck run is resumed when its revived driver task runs, and COMPENSATING stays COMPENSATING. */
    private static final String ACTIVATE = """
        UPDATE varde.flow_run
           SET activation = activation + 1,
               status = CASE WHEN status = 2 THEN 2 ELSE 0 END,
               updated_at = ?
         WHERE id = ? AND workflow_name = ? AND status IN (0, 1, 2, 7)
        RETURNING activation, generation, status, workflow_version, business_key, cancel_requested, cancel_reason,
                  input_content_type, input_payload,
                  error_json->>'type' AS error_type, error_json->>'message' AS error_message,
                  error_json->>'stackTrace' AS error_stack
        """;

    private static final String LOAD_EVENTS = """
        SELECT branch_path, seq, kind, name, status, value_type, content_type, payload,
               error_json->>'type' AS error_type, error_json->>'message' AS error_message,
               error_json->>'stackTrace' AS error_stack
          FROM varde.flow_event
         WHERE run_id = ? AND generation = ?
         ORDER BY branch_path, seq
        """;

    /** The fence of every write; a write also resets the failed-activation count, since the run made progress. */
    private static final String FENCE = """
        UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
         WHERE id = ? AND activation = ?
        """;

    private static final String INSERT_EVENT = """
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             error_json, duration_ms, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?::jsonb, ?, ?)
        """;

    /** Fused fence + event insert in one auto-commit statement (1 RTT instead of BEGIN + fence + insert + COMMIT). */
    private static final String FENCED_INSERT_EVENT = """
        WITH f AS (
            UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
             WHERE id = ? AND activation = ?
            RETURNING id
        )
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             error_json, duration_ms, created_at)
        SELECT f.id, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?::jsonb, ?, ?
          FROM f
        """;

    private static final String FENCED_UPSERT_STATE_EVENT = """
        WITH f AS (
            UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
             WHERE id = ? AND activation = ?
            RETURNING id
        ),
        st AS (
            INSERT INTO varde.flow_state (run_id, state_key, content_type, payload, updated_at)
            SELECT f.id, ?, ?, ?, ? FROM f
            ON CONFLICT (run_id, state_key) DO UPDATE
               SET content_type = EXCLUDED.content_type,
                   payload = EXCLUDED.payload,
                   updated_at = EXCLUDED.updated_at
        )
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             error_json, duration_ms, created_at)
        SELECT f.id, ?, ?, ?, ?, ?, 0, 1, NULL, ?, ?, NULL::jsonb, 0, ?
          FROM f
        """;

    private static final String FENCED_DELETE_STATE_EVENT = """
        WITH f AS (
            UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
             WHERE id = ? AND activation = ?
            RETURNING id
        ),
        st AS (
            DELETE FROM varde.flow_state s
             USING f
             WHERE s.run_id = f.id AND s.state_key = ?
        )
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             error_json, duration_ms, created_at)
        SELECT f.id, ?, ?, ?, ?, ?, 0, 1, NULL, ?, ?, NULL::jsonb, 0, ?
          FROM f
        """;

    private static final String READ_STATE = """
        SELECT content_type, payload FROM varde.flow_state WHERE run_id = ? AND state_key = ?
        """;

    private static final String PARK = """
        UPDATE varde.flow_run SET status = 1, updated_at = ? WHERE id = ? AND activation = ?
        """;

    private static final String RUN_STATUS = """
        SELECT workflow_name, status FROM varde.flow_run WHERE id = ?
        """;

    private static final String FIND_OPEN_RUN_BY_KEY = """
        SELECT id FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ? AND status IN %s
         ORDER BY created_at DESC
         LIMIT 1
        """.formatted(OPEN_STATUSES);

    private static final String INSERT_SIGNAL = """
        INSERT INTO varde.flow_signal (run_id, signal_name, dedup_key, content_type, payload, received_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, signal_name, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
        """;

    private static final String PENDING_SIGNALS = """
        SELECT id, signal_name, content_type, payload
          FROM varde.flow_signal
         WHERE run_id = ? AND consumed_at IS NULL AND signal_name = ANY (?) AND id > ?
         ORDER BY id
         LIMIT ?
        """;

    private static final String CONSUME_SIGNAL = """
        UPDATE varde.flow_signal
           SET consumed_at = ?, consumed_generation = ?, consumed_branch_path = ?, consumed_seq = ?
         WHERE id = ? AND run_id = ? AND consumed_at IS NULL
        """;

    private static final String RECORD_FAILURE = """
        UPDATE varde.flow_run
           SET failed_activations = failed_activations + ?, error_json = ?::jsonb, updated_at = ?
         WHERE id = ? AND activation = ?
        RETURNING failed_activations
        """;

    private static final String STUCK = """
        UPDATE varde.flow_run SET status = 7, error_json = ?::jsonb, updated_at = ? WHERE id = ? AND activation = ?
        """;

    private static final String BEGIN_COMPENSATION = """
        UPDATE varde.flow_run
           SET status = 2, failed_activations = 0, error_json = COALESCE(?::jsonb, error_json), updated_at = ?
         WHERE id = ? AND activation = ?
        """;

    /** The entry is there already when a run that got stuck while compensating was revived and failed forward again. */
    private static final String BEGIN_COMPENSATION_WITH_ERROR = """
        WITH f AS (
            UPDATE varde.flow_run
               SET status = 2, failed_activations = 0, error_json = COALESCE(?::jsonb, error_json), updated_at = ?
             WHERE id = ? AND activation = ?
            RETURNING id
        )
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             error_json, duration_ms, created_at)
        SELECT f.id, ?, 'comp', 0, ?, 'forward-error', 1, 1, NULL, ?, ?, ?::jsonb, 0, ?
          FROM f
        ON CONFLICT (run_id, generation, branch_path, seq) DO UPDATE
           SET error_json = EXCLUDED.error_json, created_at = EXCLUDED.created_at
        """;

    private static final String COMPENSATION_FAILED = """
        UPDATE varde.flow_run SET status = 8, error_json = ?::jsonb, updated_at = ? WHERE id = ? AND activation = ?
        """;

    private static final String CONTINUE_AS_NEW = """
        UPDATE varde.flow_run
           SET generation = generation + 1,
               input_content_type = ?,
               input_payload = ?,
               status = 0,
               failed_activations = 0,
               error_json = NULL,
               updated_at = ?
         WHERE id = ? AND activation = ?
        """;

    /** Earlier generations are never replayed again, and an entity workflow can have any number of them. */
    private static final String PRUNE_EARLIER_GENERATIONS = """
        DELETE FROM varde.flow_event WHERE run_id = ? AND generation < ?
        """;

    /** Keeps recent deduplication keys, so a signal delivered twice around a continueAsNew is still dropped. */
    private static final String PRUNE_CONSUMED_SIGNALS = """
        DELETE FROM varde.flow_signal
         WHERE run_id = ? AND consumed_at IS NOT NULL AND (dedup_key IS NULL OR consumed_at < ?)
        """;

    /** Waits for a write that is still committing (it holds the run's row) and checks the fence, changing nothing. */
    private static final String LOCK_RUN = """
        SELECT 1 FROM varde.flow_run WHERE id = ? AND activation = ? FOR UPDATE
        """;

    /** Finishes a run and tells {@code RunHandle.await} on every node, in one statement. */
    private static final String FINISH = """
        WITH finished AS (
            UPDATE varde.flow_run
               SET status = ?, output_content_type = ?, output_payload = ?, error_json = ?::jsonb,
                   finished_at = ?, updated_at = ?, expires_at = ?,
                   unique_until = CASE WHEN uniqueness_mode = 2
                                       THEN ?::timestamptz + unique_window_ms * interval '1 millisecond' END
             WHERE id = ? AND activation = ?
            RETURNING id, parent_run_id
        )
        SELECT pg_notify(?, f.id::text), p.id AS parent_id, p.workflow_name AS parent_workflow, p.status AS parent_status
          FROM finished f
          LEFT JOIN varde.flow_run p ON p.id = f.parent_run_id
        """;

    private static final String READ_RESULT = """
        SELECT status, output_content_type, output_payload, cancel_reason, parent_run_id,
               error_json->>'type' AS error_type, error_json->>'message' AS error_message,
               error_json->>'stackTrace' AS error_stack
          FROM varde.flow_run
         WHERE id = ?
        """;

    /** When the run's next scheduled activation is due (for {@link FlowTester}). */
    private static final String NEXT_DRIVER_RUN_AT = """
        SELECT min(q.run_at)
          FROM varde.run_queue q
          JOIN varde.topic t ON t.id = q.topic_id
         WHERE t.name = ? AND q.identifier = ? AND q.state = 2
        """;

    /** A run that gave up compensating goes back to COMPENSATING, since an activation skips COMPENSATION_FAILED runs. */
    private static final String REQUEST_CANCEL = """
        UPDATE varde.flow_run
           SET cancel_requested = true,
               status = CASE WHEN status = 8 THEN 2 ELSE status END,
               failed_activations = CASE WHEN status = 8 THEN 0 ELSE failed_activations END,
               cancel_reason = COALESCE(cancel_reason, ?),
               updated_at = ?
         WHERE id = ? AND status IN %s
        """.formatted(OPEN_STATUSES);

    /** Marks open descendants whose on_parent_cancel = PROPAGATE (0) as cancel_requested. */
    private static final String PROPAGATE_CANCEL = """
        WITH RECURSIVE descendants AS (
            SELECT id FROM varde.flow_run
             WHERE parent_run_id = ? AND on_parent_cancel = 0 AND status IN %s
            UNION ALL
            SELECT c.id FROM varde.flow_run c
              JOIN descendants d ON c.parent_run_id = d.id
             WHERE c.on_parent_cancel = 0 AND c.status IN %s
        )
        UPDATE varde.flow_run r
           SET cancel_requested = true,
               status = CASE WHEN r.status = 8 THEN 2 ELSE r.status END,
               failed_activations = CASE WHEN r.status = 8 THEN 0 ELSE r.failed_activations END,
               cancel_reason = COALESCE(r.cancel_reason, ?),
               updated_at = ?
          FROM descendants d
         WHERE r.id = d.id AND r.status IN %s
        RETURNING r.id, r.workflow_name, r.business_key
        """.formatted(OPEN_STATUSES, OPEN_STATUSES, OPEN_STATUSES);

    private static final String IS_CANCEL_REQUESTED = """
        SELECT cancel_requested FROM varde.flow_run WHERE id = ?
        """;

    private static final String CANCEL_REASON = """
        SELECT cancel_reason FROM varde.flow_run WHERE id = ?
        """;

    private static final String PRUNE_EXPIRED_RUNS = """
        WITH doomed AS (
            SELECT id
              FROM varde.flow_run
             WHERE expires_at IS NOT NULL AND expires_at <= ?
             ORDER BY expires_at
             LIMIT ?
               FOR UPDATE SKIP LOCKED
        )
        DELETE FROM varde.flow_run r
         USING doomed
         WHERE r.id = doomed.id
        """;

    private static final String RUN_INFO_COLUMNS = """
        id, workflow_name, business_key, status, activation, generation, workflow_version,
        parent_run_id, parent_branch_path, parent_seq, cancel_requested, cancel_reason,
        failed_activations,
        error_json->>'type' AS error_type, error_json->>'message' AS error_message,
        error_json->>'stackTrace' AS error_stack,
        created_at, updated_at, finished_at, expires_at
        """;

    private static final String READ_RUN_INFO =
        "SELECT " + RUN_INFO_COLUMNS + " FROM varde.flow_run WHERE id = ?";

    private static final String READ_CHILDREN =
        "SELECT " + RUN_INFO_COLUMNS + " FROM varde.flow_run WHERE parent_run_id = ? ORDER BY created_at ASC, id ASC LIMIT ?";

    private static final String STATUS_COUNTS_ALL = """
        SELECT status, count(*) FROM varde.flow_run GROUP BY status
        """;

    private static final String STATUS_COUNTS_BY_WORKFLOW = """
        SELECT status, count(*) FROM varde.flow_run WHERE workflow_name = ? GROUP BY status
        """;

    private static final String READ_JOURNAL = """
        SELECT generation, branch_path, seq, kind, name, status, attempt, value_type, content_type,
               COALESCE(octet_length(payload), 0) AS payload_bytes,
               error_json->>'type' AS error_type, error_json->>'message' AS error_message,
               error_json->>'stackTrace' AS error_stack,
               duration_ms, created_at
          FROM varde.flow_event
         WHERE run_id = ? AND generation = ?
         ORDER BY branch_path ASC, seq ASC
         LIMIT ?
        """;

    private static final String READ_SIGNALS = """
        SELECT id, signal_name, dedup_key, content_type,
               COALESCE(octet_length(payload), 0) AS payload_bytes,
               received_at, consumed_at, consumed_seq
          FROM varde.flow_signal
         WHERE run_id = ?
         ORDER BY id ASC
         LIMIT ?
        """;

    private static final String READ_STATE_ENTRIES = """
        SELECT state_key, content_type, COALESCE(octet_length(payload), 0) AS payload_bytes, updated_at
          FROM varde.flow_state
         WHERE run_id = ?
         ORDER BY state_key ASC
         LIMIT ?
        """;

    /** Immediately terminates an open run, fencing out any in-flight activation and notifying awaiters. */
    private static final String TERMINATE = """
        WITH ended AS (
            UPDATE varde.flow_run
               SET status = 6,
                   activation = activation + 1,
                   cancel_requested = true,
                   cancel_reason = COALESCE(?, cancel_reason),
                   finished_at = ?,
                   updated_at = ?,
                   expires_at = ?,
                   unique_until = CASE WHEN uniqueness_mode = 2
                                       THEN ?::timestamptz + unique_window_ms * interval '1 millisecond' END
             WHERE id = ? AND status IN %s
            RETURNING id, parent_run_id
        )
        SELECT pg_notify(?, e.id::text), p.id AS parent_id, p.workflow_name AS parent_workflow, p.status AS parent_status
          FROM ended e
          LEFT JOIN varde.flow_run p ON p.id = e.parent_run_id
        """.formatted(OPEN_STATUSES);

    private static final String REVIVE = """
        UPDATE varde.flow_run
           SET status = ?, failed_activations = 0, error_json = NULL, updated_at = ?
         WHERE id = ? AND status = ?
        """;

    private static final String REOPEN_SAME_GEN = """
        UPDATE varde.flow_run
           SET status = 0, failed_activations = 0, cancel_requested = false, cancel_reason = NULL,
               error_json = NULL, output_content_type = NULL, output_payload = NULL,
               finished_at = NULL, expires_at = NULL, unique_until = NULL, updated_at = ?
         WHERE id = ? AND status IN (4, 5, 6, 7)
        """;

    private static final String REOPEN_NEXT_GEN = """
        UPDATE varde.flow_run
           SET status = 0, generation = generation + 1, failed_activations = 0,
               cancel_requested = false, cancel_reason = NULL,
               error_json = NULL, output_content_type = NULL, output_payload = NULL,
               finished_at = NULL, expires_at = NULL, unique_until = NULL, updated_at = ?
         WHERE id = ? AND status IN (4, 5, 6, 7)
        """;

    private static final String CLEAR_ALL_STATE = "DELETE FROM varde.flow_state WHERE run_id = ?";

    /**
     * Journal entries after a root position: the root's own, those of parallel blocks that start after it (a branch
     * path begins with the block's root position), and everything on other paths, which is the compensation journal.
     */
    private static final String EVENTS_AFTER = """
        run_id = ? AND generation = ?
           AND CASE WHEN branch_path = '' THEN seq > ?
                    WHEN branch_path ~ '^[0-9]+/' THEN split_part(branch_path, '/', 1)::integer > ?
                    ELSE true END
        """;

    private static final String TRUNCATE_EVENTS_AFTER = "DELETE FROM varde.flow_event WHERE " + EVENTS_AFTER;

    /** State that only truncated entries published. Runs before {@link #TRUNCATE_EVENTS_AFTER}. */
    private static final String CLEAR_STATE_AFTER = """
        WITH truncated AS (
            SELECT branch_path, seq, name FROM varde.flow_event WHERE kind = 13 AND %s
        )
        DELETE FROM varde.flow_state s
         WHERE s.run_id = ?
           AND s.state_key IN (SELECT name FROM truncated)
           AND NOT EXISTS (
                SELECT 1 FROM varde.flow_event kept
                 WHERE kept.run_id = s.run_id AND kept.generation = ? AND kept.kind = 13 AND kept.name = s.state_key
                   AND NOT EXISTS (SELECT 1 FROM truncated t
                                    WHERE t.branch_path = kept.branch_path AND t.seq = kept.seq)
           )
        """.formatted(EVENTS_AFTER);

    private static final String CLEAR_COMPENSATION_JOURNAL = """
        DELETE FROM varde.flow_event WHERE run_id = ? AND generation = ? AND branch_path = 'comp'
        """;

    private static final String UNCONSUME_SIGNALS_AFTER = """
        UPDATE varde.flow_signal
           SET consumed_at = NULL, consumed_generation = NULL, consumed_branch_path = NULL, consumed_seq = NULL
         WHERE run_id = ? AND consumed_generation = ?
           AND CASE WHEN consumed_branch_path = '' THEN consumed_seq > ?
                    ELSE split_part(consumed_branch_path, '/', 1)::integer > ? END
        """;

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/flow/db/V001__varde_flow.sql";

    private final DataSource dataSource;
    private final SqlSchema schema;
    private final String doneChannel;

    FlowStore(DataSource dataSource, SqlSchema schema, String doneChannel) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.doneChannel = Objects.requireNonNull(doneChannel, "doneChannel");
    }

    /** The same store, whose statements fail once they have run for {@code timeout}. */
    FlowStore withQueryTimeout(Duration timeout) {
        return new FlowStore(QueryTimeouts.wrap(dataSource, timeout), schema, doneChannel);
    }

    /** Creates the flow tables (idempotent), serialized across nodes by an advisory lock. */
    void migrate() {
        String sql = schema.render(loadSchemaResource());
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute(schema.render("SELECT pg_advisory_xact_lock(1003, 30)"));
                st.execute(sql);
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde flow tables", e);
        }
    }

    /** For {@code finally} blocks: a broken connection must not replace the failure that broke it. */
    static void restoreAutoCommit(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException ignored) {
            // the pool discards a broken connection
        }
    }

    private static String loadSchemaResource() {
        try (InputStream in = FlowStore.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing flow schema resource: " + SCHEMA_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read flow schema resource: " + SCHEMA_RESOURCE, e);
        }
    }

    DataSource dataSource() {
        return dataSource;
    }

    /** The {@code NOTIFY} channel announcing finished runs: {@code <schema>_flow_done}. */
    String doneChannel() {
        return doneChannel;
    }

    String render(String sql) {
        return schema.render(sql);
    }

    // -------------------------------------------------------------------------
    // Records
    // -------------------------------------------------------------------------

    /** A new run as inserted by {@link #insertRun}. */
    record NewRun(UUID id, String workflow, String businessKey, short uniquenessMode, @Nullable Long uniqueWindowMs,
                  int version, CheckpointValues.Stored input, Instant now) {}

    /** A new child run as inserted by {@link #insertChildRun}. */
    record NewChildRun(UUID id, String workflow, String businessKey, short uniquenessMode, @Nullable Long uniqueWindowMs,
                       int version, UUID parentRunId, String parentBranchPath, int parentSeq, short onParentCancel,
                       CheckpointValues.Stored input, Instant now) {}

    /** A run's identity. */
    record RunRef(UUID id, String workflow, String businessKey) {}

    /** A parent run to wake when a child reaches a terminal state. */
    record ParentRef(UUID id, String workflow, RunStatus status) {}

    /** Outcome of {@link #finish} or {@link #terminate}. */
    record FinishResult(boolean finished, @Nullable ParentRef parent) {}

    /** What an activation starts from. */
    @SuppressWarnings("ArrayRecordComponent")
    record Activation(long activation, int generation, RunStatus status, int version, String businessKey,
                      boolean cancelRequested, @Nullable String cancelReason, String inputContentType, byte[] input,
                      @Nullable FlowError error) {
        boolean compensating() {
            return status == RunStatus.COMPENSATING;
        }
    }

    /** A journal entry. */
    record Event(int seq, EventKind kind, String name, short status, CheckpointValues.Stored value,
                 @Nullable FlowError error) {}

    /** A finished or current run as {@link RunHandle} reads it. */
    @SuppressWarnings("ArrayRecordComponent")
    record Result(RunStatus status, @Nullable String outputContentType, byte @Nullable [] output,
                  @Nullable String cancelReason, @Nullable FlowError error, @Nullable UUID parentRunId) {}

    // -------------------------------------------------------------------------
    // Starting runs
    // -------------------------------------------------------------------------

    /** The run that currently claims {@code (workflow, businessKey)}, if any. */
    @Nullable UUID findClaimingRun(Connection conn, String workflow, String businessKey, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_CLAIMING_RUN))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1, UUID.class) : null;
            }
        }
    }

    /** Inserts a run; false when another run claims its key (or won a concurrent start). */
    boolean insertRun(Connection conn, NewRun run) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_RUN))) {
            ps.setObject(1, run.id());
            ps.setString(2, run.workflow());
            ps.setString(3, run.businessKey());
            ps.setShort(4, run.uniquenessMode());
            if (run.uniqueWindowMs() != null) {
                ps.setLong(5, run.uniqueWindowMs());
            } else {
                ps.setNull(5, Types.BIGINT);
            }
            ps.setInt(6, run.version());
            ps.setString(7, run.input().contentType());
            ps.setBytes(8, run.input().payload());
            ps.setTimestamp(9, Timestamp.from(run.now()));
            ps.setTimestamp(10, Timestamp.from(run.now()));
            return ps.executeUpdate() == 1;
        }
    }

    /** Inserts a child run linked to {@code run.parentRunId()}; false when another run claims its key. */
    boolean insertChildRun(Connection conn, NewChildRun run) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_CHILD_RUN))) {
            ps.setObject(1, run.id());
            ps.setString(2, run.workflow());
            ps.setString(3, run.businessKey());
            ps.setShort(4, run.uniquenessMode());
            if (run.uniqueWindowMs() != null) {
                ps.setLong(5, run.uniqueWindowMs());
            } else {
                ps.setNull(5, Types.BIGINT);
            }
            ps.setInt(6, run.version());
            ps.setObject(7, run.parentRunId());
            ps.setString(8, run.parentBranchPath());
            ps.setInt(9, run.parentSeq());
            ps.setShort(10, run.onParentCancel());
            ps.setString(11, run.input().contentType());
            ps.setBytes(12, run.input().payload());
            ps.setTimestamp(13, Timestamp.from(run.now()));
            ps.setTimestamp(14, Timestamp.from(run.now()));
            return ps.executeUpdate() == 1;
        }
    }

    @Nullable RunRef findRun(UUID id) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN))) {
            ps.setObject(1, id);
            return readRef(ps);
        }
    }

    /** The newest run of {@code workflow} with {@code businessKey}. */
    @Nullable RunRef findRun(String workflow, String businessKey) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN_BY_KEY))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            return readRef(ps);
        }
    }

    private static @Nullable RunRef readRef(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                return null;
            }
            return new RunRef(rs.getObject("id", UUID.class), rs.getString("workflow_name"),
                rs.getString("business_key"));
        }
    }

    // -------------------------------------------------------------------------
    // Activations
    // -------------------------------------------------------------------------

    /** An activation and its loaded journal, fetched on a single borrowed connection. */
    record ActivatedRun(Activation activation, Map<String, Map<Integer, Event>> journal) {}

    /** Starts an activation of an open run and loads its journal on one connection, or returns null when finished/gone. */
    @Nullable ActivatedRun activateWithJournal(UUID runId, String workflow, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            Activation activation;
            try (PreparedStatement ps = conn.prepareStatement(render(ACTIVATE))) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setObject(2, runId);
                ps.setString(3, workflow);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    byte[] input = rs.getBytes("input_payload");
                    String errorType = rs.getString("error_type");
                    FlowError error = errorType == null ? null
                        : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                    activation = new Activation(
                        rs.getLong("activation"),
                        rs.getInt("generation"),
                        RunStatus.of(rs.getShort("status")),
                        rs.getInt("workflow_version"),
                        rs.getString("business_key"),
                        rs.getBoolean("cancel_requested"),
                        rs.getString("cancel_reason"),
                        rs.getString("input_content_type"),
                        input != null ? input : new byte[0],
                        error);
                }
            }
            // Separate auto-commit statement on the same connection takes a fresh READ COMMITTED snapshot
            // after ACTIVATE waited on any in-flight fenced write's row lock.
            return new ActivatedRun(activation, loadJournal(conn, runId, activation.generation()));
        }
    }

    private Map<String, Map<Integer, Event>> loadJournal(Connection conn, UUID runId, int generation)
        throws SQLException {
        Map<String, Map<Integer, Event>> byBranch = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(render(LOAD_EVENTS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String branchPath = rs.getString("branch_path");
                    byte[] payload = rs.getBytes("payload");
                    String contentType = rs.getString("content_type");
                    String errorType = rs.getString("error_type");
                    FlowError error = errorType == null ? null
                        : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                    Event event = new Event(
                        rs.getInt("seq"),
                        EventKind.of(rs.getShort("kind")),
                        rs.getString("name"),
                        rs.getShort("status"),
                        new CheckpointValues.Stored(rs.getString("value_type"),
                            contentType != null ? contentType : CheckpointValues.VOID,
                            payload != null ? payload : new byte[0]),
                        error);
                    byBranch.computeIfAbsent(branchPath, _ -> new HashMap<>()).put(event.seq(), event);
                }
            }
        }
        return byBranch;
    }

    /**
     * The journal as it is once every write in flight has committed, or null when fenced out. An activation reads it
     * again to see what the losing branches of a race recorded before they stopped.
     */
    @Nullable Map<String, Map<Integer, Event>> reloadJournal(UUID runId, long activation, int generation)
        throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement ps = conn.prepareStatement(render(LOCK_RUN))) {
                ps.setObject(1, runId);
                ps.setLong(2, activation);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                }
            }
            return loadJournal(conn, runId, generation);
        }
    }

    /** Runs the fence of an activation on {@code conn}; false when a newer activation took over. */
    boolean fence(Connection conn, UUID runId, long activation, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FENCE))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            return ps.executeUpdate() == 1;
        }
    }

    /** Single-statement auto-commit fence + event insert; returns false when fenced out. */
    boolean fencedInsertEvent(UUID runId, long activation, int generation, String branchPath, int seq, EventKind kind,
                              String name, short status, CheckpointValues.Stored value, @Nullable FlowError error,
                              long durationMs, Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_INSERT_EVENT))) {
            ps.setTimestamp(1, ts);
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setInt(4, generation);
            ps.setString(5, branchPath);
            ps.setInt(6, seq);
            ps.setShort(7, kind.code());
            ps.setString(8, name);
            ps.setShort(9, status);
            ps.setString(10, value.valueType());
            ps.setString(11, value.contentType());
            ps.setBytes(12, value.payload());
            ps.setString(13, error != null ? toJson(error) : null);
            ps.setInt(14, (int) Math.min(Integer.MAX_VALUE, Math.max(0, durationMs)));
            ps.setTimestamp(15, ts);
            return ps.executeUpdate() == 1;
        }
    }

    /** Single-statement auto-commit fence + state upsert/delete + journal event; returns false when fenced out. */
    boolean fencedPublishState(UUID runId, long activation, int generation, String branchPath, int seq,
                               String key, CheckpointValues.@Nullable Stored state, Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        CheckpointValues.Stored voidVal = CheckpointValues.voidResult();
        if (state == null) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(render(FENCED_DELETE_STATE_EVENT))) {
                ps.setTimestamp(1, ts);
                ps.setObject(2, runId);
                ps.setLong(3, activation);
                ps.setString(4, key);
                ps.setInt(5, generation);
                ps.setString(6, branchPath);
                ps.setInt(7, seq);
                ps.setShort(8, EventKind.STATE.code());
                ps.setString(9, key);
                ps.setString(10, voidVal.contentType());
                ps.setBytes(11, voidVal.payload());
                ps.setTimestamp(12, ts);
                return ps.executeUpdate() == 1;
            }
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_UPSERT_STATE_EVENT))) {
            ps.setTimestamp(1, ts);
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setString(4, key);
            ps.setString(5, state.contentType());
            ps.setBytes(6, state.payload());
            ps.setTimestamp(7, ts);
            ps.setInt(8, generation);
            ps.setString(9, branchPath);
            ps.setInt(10, seq);
            ps.setShort(11, EventKind.STATE.code());
            ps.setString(12, key);
            ps.setString(13, voidVal.contentType());
            ps.setBytes(14, voidVal.payload());
            ps.setTimestamp(15, ts);
            return ps.executeUpdate() == 1;
        }
    }

    void insertEvent(Connection conn, UUID runId, int generation, String branchPath, int seq, EventKind kind,
                     String name, CheckpointValues.Stored value, long durationMs, Instant now) throws SQLException {
        insertEvent(conn, runId, generation, branchPath, seq, kind, name, (short) 0, value, null, durationMs, now);
    }

    void insertEvent(Connection conn, UUID runId, int generation, String branchPath, int seq, EventKind kind,
                     String name, short status, CheckpointValues.Stored value, @Nullable FlowError error,
                     long durationMs, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_EVENT))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setString(3, branchPath);
            ps.setInt(4, seq);
            ps.setShort(5, kind.code());
            ps.setString(6, name);
            ps.setShort(7, status);
            ps.setString(8, value.valueType());
            ps.setString(9, value.contentType());
            ps.setBytes(10, value.payload());
            ps.setString(11, error != null ? toJson(error) : null);
            ps.setInt(12, (int) Math.min(Integer.MAX_VALUE, Math.max(0, durationMs)));
            ps.setTimestamp(13, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    /** {@code [content_type, payload]} of a state value, or null. */
    CheckpointValues.@Nullable Stored readState(UUID runId, String key) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_STATE))) {
            ps.setObject(1, runId);
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                byte[] payload = rs.getBytes("payload");
                return new CheckpointValues.Stored(null, rs.getString("content_type"),
                    payload != null ? payload : new byte[0]);
            }
        }
    }

    /** Marks the run waiting on {@code conn} (the driver task's completion transaction), unless fenced out. */
    void park(Connection conn, UUID runId, long activation, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(PARK))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.executeUpdate();
        }
    }

    /** A run's workflow and status, or null when it does not exist. */
    record RunState(String workflow, RunStatus status) {}

    @Nullable RunState runState(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(RUN_STATUS))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new RunState(rs.getString(1), RunStatus.of(rs.getShort(2))) : null;
            }
        }
    }

    /** The newest open run of {@code workflow} for {@code businessKey}. */
    @Nullable UUID findOpenRun(Connection conn, String workflow, String businessKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_OPEN_RUN_BY_KEY))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1, UUID.class) : null;
            }
        }
    }

    /** Stores a signal; false when one with the same name and dedup key was already stored. */
    boolean insertSignal(Connection conn, UUID runId, String name, @Nullable String dedupKey,
                         CheckpointValues.Stored payload, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_SIGNAL))) {
            ps.setObject(1, runId);
            ps.setString(2, name);
            ps.setString(3, dedupKey);
            ps.setString(4, payload.contentType());
            ps.setBytes(5, payload.payload());
            ps.setTimestamp(6, Timestamp.from(now));
            return ps.executeUpdate() == 1;
        }
    }

    /** An unconsumed signal. */
    record PendingSignal(long id, String name, CheckpointValues.Stored payload) {}

    /** Up to {@code limit} unconsumed signals named in {@code names} with ids above {@code afterId}, oldest first. */
    List<PendingSignal> pendingSignals(UUID runId, String[] names, long afterId, int limit)
        throws SQLException {
        List<PendingSignal> signals = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PENDING_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setArray(2, conn.createArrayOf("text", names));
            ps.setLong(3, afterId);
            ps.setInt(4, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    byte[] payload = rs.getBytes("payload");
                    signals.add(new PendingSignal(rs.getLong("id"), rs.getString("signal_name"),
                        new CheckpointValues.Stored(null, rs.getString("content_type"),
                            payload != null ? payload : new byte[0])));
                }
            }
        }
        return signals;
    }

    /** Marks a signal consumed by the journal entry at {@code seq} of {@code branchPath}; false if it already was. */
    boolean consumeSignal(Connection conn, UUID runId, long signalId, int generation, String branchPath, int seq,
                          Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONSUME_SIGNAL))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, generation);
            ps.setString(3, branchPath);
            ps.setInt(4, seq);
            ps.setLong(5, signalId);
            ps.setObject(6, runId);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Records a failed activation and returns how many failed in a row (including this one, unless
     * {@code counted} is false), or null when fenced out.
     */
    @Nullable Integer recordFailure(UUID runId, long activation, boolean counted, FlowError error, Instant now)
        throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(RECORD_FAILURE))) {
            ps.setInt(1, counted ? 1 : 0);
            ps.setString(2, toJson(error));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        }
    }

    /** Marks the run stuck; false when fenced out. */
    boolean stuck(UUID runId, long activation, FlowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(STUCK))) {
            ps.setString(1, toJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() == 1;
        }
    }

    /** Transitions the run to COMPENSATING, resetting failed_activations for compensation retries; false when fenced out. */
    boolean beginCompensation(UUID runId, long activation, int generation, @Nullable FlowError forwardError,
                              Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        if (forwardError == null) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(render(BEGIN_COMPENSATION))) {
                ps.setString(1, null);
                ps.setTimestamp(2, ts);
                ps.setObject(3, runId);
                ps.setLong(4, activation);
                return ps.executeUpdate() == 1;
            }
        }
        String errorJson = toJson(forwardError);
        CheckpointValues.Stored voidVal = CheckpointValues.voidResult();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(BEGIN_COMPENSATION_WITH_ERROR))) {
            ps.setString(1, errorJson);
            ps.setTimestamp(2, ts);
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            ps.setInt(5, generation);
            ps.setShort(6, EventKind.STEP.code());
            ps.setString(7, voidVal.contentType());
            ps.setBytes(8, voidVal.payload());
            ps.setString(9, errorJson);
            ps.setTimestamp(10, ts);
            return ps.executeUpdate() == 1;
        }
    }

    /** Marks the run COMPENSATION_FAILED; false when fenced out. */
    boolean compensationFailed(UUID runId, long activation, FlowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(COMPENSATION_FAILED))) {
            ps.setString(1, toJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Advances the run from {@code generation} to the next one with new input, deleting the journal and the consumed
     * signals it no longer needs; false when fenced out. Consumed deduplication keys stay until
     * {@code dedupKeepAfter}.
     */
    boolean continueAsNew(Connection conn, UUID runId, long activation, int generation,
                          CheckpointValues.Stored nextInput, Instant now, Instant dedupKeepAfter) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONTINUE_AS_NEW))) {
            ps.setString(1, nextInput.contentType());
            ps.setBytes(2, nextInput.payload());
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            if (ps.executeUpdate() != 1) {
                return false;
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_EARLIER_GENERATIONS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation + 1);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_CONSUMED_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setTimestamp(2, Timestamp.from(dedupKeepAfter));
            ps.executeUpdate();
        }
        return true;
    }

    /**
     * Finishes the run on {@code conn} as completed (with {@code output}) or failed (with {@code error}), and reports
     * any parent to wake. Runs in the driver task's completion transaction: the wake-ups it calls for commit with it.
     */
    FinishResult finish(Connection conn, UUID runId, long activation, RunStatus status,
                        CheckpointValues.@Nullable Stored output, @Nullable FlowError error, Instant now,
                        Instant expiresAt) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FINISH))) {
            ps.setShort(1, status.code());
            ps.setString(2, output != null ? output.contentType() : null);
            ps.setBytes(3, output != null ? output.payload() : null);
            ps.setString(4, error != null ? toJson(error) : null);
            ps.setTimestamp(5, Timestamp.from(now));
            ps.setTimestamp(6, Timestamp.from(now));
            ps.setTimestamp(7, Timestamp.from(expiresAt));
            ps.setTimestamp(8, Timestamp.from(now));
            ps.setObject(9, runId);
            ps.setLong(10, activation);
            ps.setString(11, doneChannel);
            try (ResultSet rs = ps.executeQuery()) {
                return readFinishResult(rs);
            }
        }
    }

    private static FinishResult readFinishResult(ResultSet rs) throws SQLException {
        if (!rs.next()) {
            return new FinishResult(false, null);
        }
        UUID parentId = rs.getObject("parent_id", UUID.class);
        if (parentId == null) {
            return new FinishResult(true, null);
        }
        return new FinishResult(true, new ParentRef(parentId, rs.getString("parent_workflow"),
            RunStatus.of(rs.getShort("parent_status"))));
    }

    @Nullable Result readResult(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_RESULT))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String errorType = rs.getString("error_type");
                FlowError error = errorType == null ? null
                    : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                return new Result(
                    RunStatus.of(rs.getShort("status")),
                    rs.getString("output_content_type"),
                    rs.getBytes("output_payload"),
                    rs.getString("cancel_reason"),
                    error,
                    rs.getObject("parent_run_id", UUID.class));
            }
        }
    }

    @Nullable Instant nextDriverRunAt(String topic, UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(NEXT_DRIVER_RUN_AT))) {
            ps.setString(1, topic);
            ps.setString(2, runId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                Timestamp at = rs.next() ? rs.getTimestamp(1) : null;
                return at != null ? at.toInstant() : null;
            }
        }
    }

    /** Marks an open run for cancellation; false if the run does not exist or is already terminal. */
    boolean requestCancel(Connection conn, UUID runId, @Nullable String reason, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(REQUEST_CANCEL))) {
            ps.setString(1, reason);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            return ps.executeUpdate() == 1;
        }
    }

    /** Marks all open propagating descendants of {@code parentRunId} for cancellation and returns them. */
    List<RunRef> propagateCancel(Connection conn, UUID parentRunId, @Nullable String reason, Instant now)
        throws SQLException {
        List<RunRef> cancelled = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(render(PROPAGATE_CANCEL))) {
            ps.setObject(1, parentRunId);
            ps.setString(2, reason);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    cancelled.add(new RunRef(rs.getObject("id", UUID.class), rs.getString("workflow_name"),
                        rs.getString("business_key")));
                }
            }
        }
        return cancelled;
    }

    boolean isCancelRequested(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(IS_CANCEL_REQUESTED))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    @Nullable String cancelReason(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return cancelReason(conn, runId);
        }
    }

    @Nullable String cancelReason(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CANCEL_REASON))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /** Deletes up to {@code limit} expired terminal runs ({@code expires_at <= now}); returns how many. */
    int pruneExpiredRuns(Instant now, int limit) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PRUNE_EXPIRED_RUNS))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    // -------------------------------------------------------------------------
    // Admin queries and mutations
    // -------------------------------------------------------------------------

    FlowAdmin.@Nullable RunInfo readRunInfo(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            return readRunInfo(conn, runId);
        }
    }

    FlowAdmin.@Nullable RunInfo readRunInfo(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(READ_RUN_INFO))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? mapRunInfo(rs) : null;
            }
        }
    }

    List<FlowAdmin.RunInfo> readChildren(UUID parentRunId, int limit) throws SQLException {
        List<FlowAdmin.RunInfo> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_CHILDREN))) {
            ps.setObject(1, parentRunId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapRunInfo(rs));
                }
            }
        }
        return result;
    }

    List<FlowAdmin.RunInfo> listRuns(FlowAdmin.RunQuery query) throws SQLException {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT ").append(RUN_INFO_COLUMNS).append(" FROM varde.flow_run");
        appendRunQueryWhere(sql, params, query);
        sql.append(" ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?");
        params.add(query.limit());
        params.add(query.offset());

        List<FlowAdmin.RunInfo> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(sql.toString()))) {
            bindParams(conn, ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapRunInfo(rs));
                }
            }
        }
        return result;
    }

    long countRuns(FlowAdmin.RunQuery query) throws SQLException {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT count(*) FROM varde.flow_run");
        appendRunQueryWhere(sql, params, query);
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(sql.toString()))) {
            bindParams(conn, ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    Map<RunStatus, Long> statusCounts(@Nullable String workflowName) throws SQLException {
        Map<RunStatus, Long> counts = new java.util.EnumMap<>(RunStatus.class);
        String sql = workflowName == null ? STATUS_COUNTS_ALL : STATUS_COUNTS_BY_WORKFLOW;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(sql))) {
            if (workflowName != null) {
                ps.setString(1, workflowName);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    counts.put(RunStatus.of(rs.getShort(1)), rs.getLong(2));
                }
            }
        }
        return counts;
    }

    List<FlowAdmin.JournalEntry> readJournal(UUID runId, int generation, int limit) throws SQLException {
        List<FlowAdmin.JournalEntry> entries = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_JOURNAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String errType = rs.getString("error_type");
                    FlowError error = errType == null ? null
                        : new FlowError(errType, rs.getString("error_message"), rs.getString("error_stack"));
                    int durRaw = rs.getInt("duration_ms");
                    Integer durationMs = rs.wasNull() ? null : durRaw;
                    entries.add(new FlowAdmin.JournalEntry(
                        rs.getInt("generation"),
                        rs.getString("branch_path"),
                        rs.getInt("seq"),
                        EventKind.of(rs.getShort("kind")),
                        rs.getString("name"),
                        rs.getShort("status"),
                        rs.getInt("attempt"),
                        rs.getString("value_type"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        error,
                        durationMs,
                        rs.getTimestamp("created_at").toInstant()));
                }
            }
        }
        return entries;
    }

    List<FlowAdmin.SignalInfo> readSignals(UUID runId, int limit) throws SQLException {
        List<FlowAdmin.SignalInfo> signals = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp consumedAt = rs.getTimestamp("consumed_at");
                    int consumedSeqRaw = rs.getInt("consumed_seq");
                    Integer consumedSeq = rs.wasNull() ? null : consumedSeqRaw;
                    signals.add(new FlowAdmin.SignalInfo(
                        rs.getLong("id"),
                        rs.getString("signal_name"),
                        rs.getString("dedup_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("received_at").toInstant(),
                        consumedAt != null ? consumedAt.toInstant() : null,
                        consumedSeq));
                }
            }
        }
        return signals;
    }

    List<FlowAdmin.StateEntry> readStateEntries(UUID runId, int limit) throws SQLException {
        List<FlowAdmin.StateEntry> entries = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_STATE_ENTRIES))) {
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    entries.add(new FlowAdmin.StateEntry(
                        rs.getString("state_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("updated_at").toInstant()));
                }
            }
        }
        return entries;
    }

    FinishResult terminate(Connection conn, UUID runId, @Nullable String reason, Instant now, Instant expiresAt)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(TERMINATE))) {
            ps.setString(1, reason);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setTimestamp(4, Timestamp.from(expiresAt));
            ps.setTimestamp(5, Timestamp.from(now));
            ps.setObject(6, runId);
            ps.setString(7, doneChannel);
            try (ResultSet rs = ps.executeQuery()) {
                return readFinishResult(rs);
            }
        }
    }

    boolean revive(Connection conn, UUID runId, RunStatus expected, RunStatus target, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(REVIVE))) {
            ps.setShort(1, target.code());
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setShort(4, expected.code());
            return ps.executeUpdate() == 1;
        }
    }

    boolean reopen(Connection conn, UUID runId, boolean nextGeneration, Instant now) throws SQLException {
        String sql = nextGeneration ? REOPEN_NEXT_GEN : REOPEN_SAME_GEN;
        try (PreparedStatement ps = conn.prepareStatement(render(sql))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            return ps.executeUpdate() == 1;
        }
    }

    void clearAllState(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CLEAR_ALL_STATE))) {
            ps.setObject(1, runId);
            ps.executeUpdate();
        }
    }

    void truncateEventsAfter(Connection conn, UUID runId, int generation, int upToSeq) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CLEAR_STATE_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.setObject(5, runId);
            ps.setInt(6, generation);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(render(TRUNCATE_EVENTS_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.executeUpdate();
        }
    }

    /** Forgets which compensations ran, so the run can compensate again if it fails again. */
    void clearCompensationJournal(Connection conn, UUID runId, int generation) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CLEAR_COMPENSATION_JOURNAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.executeUpdate();
        }
    }

    void unconsumeSignalsAfter(Connection conn, UUID runId, int generation, int upToSeq) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(UNCONSUME_SIGNALS_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.executeUpdate();
        }
    }

    private static void appendRunQueryWhere(StringBuilder sql, List<Object> params, FlowAdmin.RunQuery query) {
        List<String> clauses = new ArrayList<>();
        if (query.workflowName() != null) {
            clauses.add("workflow_name = ?");
            params.add(query.workflowName());
        }
        if (!query.statuses().isEmpty()) {
            clauses.add("status = ANY (?)");
            Short[] codes = query.statuses().stream().map(RunStatus::code).toArray(Short[]::new);
            params.add(codes);
        }
        if (query.businessKey() != null) {
            clauses.add("business_key = ?");
            params.add(query.businessKey());
        }
        if (query.businessKeyPrefix() != null) {
            clauses.add("business_key LIKE ? ESCAPE '\\'");
            params.add(escapeLike(query.businessKeyPrefix()) + "%");
        }
        if (query.parentRunId() != null) {
            clauses.add("parent_run_id = ?");
            params.add(query.parentRunId());
        }
        if (query.createdAfter() != null) {
            clauses.add("created_at >= ?");
            params.add(query.createdAfter());
        }
        if (query.createdBefore() != null) {
            clauses.add("created_at < ?");
            params.add(query.createdBefore());
        }
        if (!clauses.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", clauses));
        }
    }

    private static String escapeLike(String prefix) {
        return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static void bindParams(Connection conn, PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            Object p = params.get(i);
            int idx = i + 1;
            switch (p) {
                case String s -> ps.setString(idx, s);
                case Integer n -> ps.setInt(idx, n);
                case UUID u -> ps.setObject(idx, u);
                case Instant t -> ps.setTimestamp(idx, Timestamp.from(t));
                case Short[] arr -> ps.setArray(idx, conn.createArrayOf("smallint", arr));
                default -> ps.setObject(idx, p);
            }
        }
    }

    private static FlowAdmin.RunInfo mapRunInfo(ResultSet rs) throws SQLException {
        String errorType = rs.getString("error_type");
        FlowError error = errorType == null ? null
            : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
        int parentSeqRaw = rs.getInt("parent_seq");
        Integer parentSeq = rs.wasNull() ? null : parentSeqRaw;
        Timestamp finishedAt = rs.getTimestamp("finished_at");
        Timestamp expiresAt = rs.getTimestamp("expires_at");
        return new FlowAdmin.RunInfo(
            rs.getObject("id", UUID.class),
            rs.getString("workflow_name"),
            rs.getString("business_key"),
            RunStatus.of(rs.getShort("status")),
            rs.getLong("activation"),
            rs.getInt("generation"),
            rs.getInt("workflow_version"),
            rs.getObject("parent_run_id", UUID.class),
            rs.getString("parent_branch_path"),
            parentSeq,
            rs.getBoolean("cancel_requested"),
            rs.getString("cancel_reason"),
            rs.getInt("failed_activations"),
            error,
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant(),
            finishedAt != null ? finishedAt.toInstant() : null,
            expiresAt != null ? expiresAt.toInstant() : null);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    static String toJson(FlowError error) {
        StringBuilder sb = new StringBuilder(128).append("{\"type\":");
        appendJsonString(sb, error.type());
        if (error.message() != null) {
            sb.append(",\"message\":");
            appendJsonString(sb, error.message());
        }
        if (error.stackTrace() != null) {
            sb.append(",\"stackTrace\":");
            appendJsonString(sb, error.stackTrace());
        }
        return sb.append('}').toString();
    }

    private static void appendJsonString(StringBuilder sb, String value) {
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    // Postgres jsonb rejects \u0000; drop it.
                    if (c == 0) {
                        continue;
                    }
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
