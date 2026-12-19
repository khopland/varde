package io.github.khopland.varde.workflow;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Operator API for inspecting and managing durable workflow runs, obtained via {@link VardeWorkflows#admin()}.
 */
public final class WorkflowAdmin {

    private final VardeWorkflows workflows;
    private final @Nullable Duration queryTimeout;

    WorkflowAdmin(VardeWorkflows workflows) {
        this(workflows, null);
    }

    private WorkflowAdmin(VardeWorkflows workflows, @Nullable Duration queryTimeout) {
        this.workflows = Objects.requireNonNull(workflows, "workflows");
        this.queryTimeout = queryTimeout;
    }

    public WorkflowAdmin withQueryTimeout(Duration timeout) {
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("A query timeout must be positive, not " + timeout);
        }
        return new WorkflowAdmin(workflows, timeout);
    }

    private WorkflowAdminStore store() {
        WorkflowStore base = workflows.runtime().store();
        return new WorkflowAdminStore(queryTimeout == null ? base : base.withQueryTimeout(queryTimeout));
    }

    private static int checkLimit(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return limit;
    }

    // -------------------------------------------------------------------------
    // Queries
    // -------------------------------------------------------------------------

    public List<String> registeredWorkflows() {
        return workflows.registeredWorkflowNames();
    }

    /** Returns the static compiled step graph for {@code workflowName}, or empty if not registered. */
    public Optional<List<StepDescriptor>> stepGraph(String workflowName) {
        Objects.requireNonNull(workflowName, "workflowName");
        WorkflowDefinition<?, ?> def = workflows.definitionByName(workflowName);
        return def == null ? Optional.empty() : Optional.of(def.workflow().stepGraph());
    }

    public Optional<RunInfo> run(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        try {
            return Optional.ofNullable(store().readRunInfo(runId));
        } catch (SQLException e) {
            throw new VardeException("Failed to read run " + runId, e);
        }
    }

    public List<RunInfo> runs(RunQuery query) {
        Objects.requireNonNull(query, "query");
        try {
            return store().listRuns(query);
        } catch (SQLException e) {
            throw new VardeException("Failed to list workflow runs", e);
        }
    }

    public long countRuns(RunQuery query) {
        Objects.requireNonNull(query, "query");
        try {
            return store().countRuns(query);
        } catch (SQLException e) {
            throw new VardeException("Failed to count workflow runs", e);
        }
    }

    public Map<RunStatus, Long> statusCounts(@Nullable String workflowName) {
        try {
            return store().statusCounts(workflowName);
        } catch (SQLException e) {
            throw new VardeException("Failed to count workflow runs by status", e);
        }
    }

    public List<JournalEntry> journal(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        try {
            WorkflowAdminStore adminStore = store();
            RunInfo info = adminStore.readRunInfo(runId);
            if (info == null) {
                return List.of();
            }
            return adminStore.readJournal(runId, info.generation(), Integer.MAX_VALUE);
        } catch (SQLException e) {
            throw new VardeException("Failed to read journal of run " + runId, e);
        }
    }

    public List<JournalEntry> journal(UUID runId, int generation) {
        return journal(runId, generation, Integer.MAX_VALUE);
    }

    public List<JournalEntry> journal(UUID runId, int generation, int limit) {
        Objects.requireNonNull(runId, "runId");
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be >= 0");
        }
        checkLimit(limit);
        try {
            return store().readJournal(runId, generation, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read journal of run " + runId, e);
        }
    }

    public List<SignalInfo> signals(UUID runId) {
        return signals(runId, Integer.MAX_VALUE);
    }

    public List<SignalInfo> signals(UUID runId, int limit) {
        Objects.requireNonNull(runId, "runId");
        checkLimit(limit);
        try {
            return store().readSignals(runId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read signals of run " + runId, e);
        }
    }

    public List<RunInfo> children(UUID parentRunId) {
        return children(parentRunId, Integer.MAX_VALUE);
    }

    public List<RunInfo> children(UUID parentRunId, int limit) {
        Objects.requireNonNull(parentRunId, "parentRunId");
        checkLimit(limit);
        try {
            return store().readChildren(parentRunId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read children of run " + parentRunId, e);
        }
    }

    public List<StateEntry> state(UUID runId) {
        return state(runId, Integer.MAX_VALUE);
    }

    public List<StateEntry> state(UUID runId, int limit) {
        Objects.requireNonNull(runId, "runId");
        checkLimit(limit);
        try {
            return store().readStateEntries(runId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read state entries of run " + runId, e);
        }
    }

    // -------------------------------------------------------------------------
    // Operator actions
    // -------------------------------------------------------------------------

    public boolean cancel(UUID runId, @Nullable String reason) {
        return workflows.cancel(runId, reason);
    }

    public boolean terminate(UUID runId, @Nullable String reason) {
        Objects.requireNonNull(runId, "runId");
        WorkflowRuntime rt = workflows.runtime();
        WorkflowAdminStore adminStore = store();
        Instant now = rt.now();
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                RunInfo info = adminStore.readRunInfo(runId);
                if (info == null || !info.status().isOpen()) {
                    conn.rollback();
                    return false;
                }
                WorkflowDefinition<?, ?> def = workflows.definitionByName(info.workflowName());
                Duration retention = def != null ? def.options().retention() : WorkflowOptions.DEFAULT_RETENTION;
                WorkflowStore.FinishedParent fp = adminStore.terminate(conn, runId, reason, now, now.plus(retention));
                if (fp == null) {
                    conn.rollback();
                    return false;
                }
                List<WorkflowStore.RunRef> cancelledChildren = rt.store().propagateCancel(conn, runId, reason, now);
                pusher = rt.varde().on(conn);
                if (fp.parentId() != null && fp.parentWorkflow() != null && fp.parentStatus() == RunStatus.WAITING) {
                    WorkflowWaiter.enqueueDriverTask(
                        pusher, WorkflowDefinition.TOPIC_PREFIX + fp.parentWorkflow(),
                        fp.parentId(), StartOptions.defaults(), now);
                }
                for (WorkflowStore.RunRef child : cancelledChildren) {
                    WorkflowWaiter.enqueueDriverTask(
                        pusher, WorkflowDefinition.TOPIC_PREFIX + child.workflowName(),
                        child.id(), StartOptions.defaults(), now);
                }
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to terminate run " + runId, e);
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        return true;
    }

    public boolean revive(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        WorkflowRuntime rt = workflows.runtime();
        WorkflowAdminStore adminStore = store();
        Instant now = rt.now();
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                RunInfo info = adminStore.readRunInfo(runId);
                if (info == null) {
                    conn.rollback();
                    return false;
                }
                RunStatus toStatus;
                if (info.status() == RunStatus.STUCK) {
                    toStatus = RunStatus.RUNNING;
                } else if (info.status() == RunStatus.COMPENSATION_FAILED) {
                    toStatus = RunStatus.COMPENSATING;
                } else {
                    conn.rollback();
                    return false;
                }
                if (!adminStore.revive(conn, runId, info.status(), toStatus, now)) {
                    conn.rollback();
                    return false;
                }
                pusher = rt.varde().on(conn);
                WorkflowWaiter.enqueueDriverTask(
                    pusher, WorkflowDefinition.TOPIC_PREFIX + info.workflowName(),
                    runId, StartOptions.defaults(), now);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to revive run " + runId, e);
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        return true;
    }

    public boolean retryFromFailure(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        WorkflowRuntime rt = workflows.runtime();
        WorkflowAdminStore adminStore = store();
        Instant now = rt.now();
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                RunInfo info = adminStore.readRunInfo(runId);
                if (info == null || !adminStore.reopenSameGen(conn, runId, now)) {
                    conn.rollback();
                    return false;
                }
                adminStore.clearCompensationEvents(conn, runId, info.generation());
                pusher = rt.varde().on(conn);
                WorkflowWaiter.enqueueDriverTask(
                    pusher, WorkflowDefinition.TOPIC_PREFIX + info.workflowName(),
                    runId, StartOptions.defaults(), now);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            if ("23505".equals(e.getSQLState())) {
                throw new IllegalStateException("Another run already claims its business key", e);
            }
            throw new VardeException("Failed to retry run " + runId + " from failure", e);
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        return true;
    }

    public boolean rerunFromStart(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        WorkflowRuntime rt = workflows.runtime();
        WorkflowAdminStore adminStore = store();
        Instant now = rt.now();
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                RunInfo info = adminStore.readRunInfo(runId);
                if (info == null || !adminStore.reopenNextGen(conn, runId, now)) {
                    conn.rollback();
                    return false;
                }
                adminStore.clearAllState(conn, runId);
                pusher = rt.varde().on(conn);
                WorkflowWaiter.enqueueDriverTask(
                    pusher, WorkflowDefinition.TOPIC_PREFIX + info.workflowName(),
                    runId, StartOptions.defaults(), now);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            if ("23505".equals(e.getSQLState())) {
                throw new IllegalStateException("Another run already claims its business key", e);
            }
            throw new VardeException("Failed to rerun " + runId + " from start", e);
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        return true;
    }

    /**
     * Resets {@code runId} so {@code stepPath} and every step recorded at or after its ordinal are removed
     * and re-executed. Signals consumed by removed steps are returned to the inbox.
     */
    public boolean resetToStep(UUID runId, String stepPath) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(stepPath, "stepPath");
        if (stepPath.isBlank()) {
            throw new IllegalArgumentException("stepPath must not be blank");
        }
        WorkflowRuntime rt = workflows.runtime();
        WorkflowAdminStore adminStore = store();
        Instant now = rt.now();
        Varde.Pusher pusher = null;
        try (Connection conn = rt.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try {
                RunInfo info = adminStore.readRunInfo(runId);
                if (info == null) {
                    conn.rollback();
                    return false;
                }
                Integer ordinal = adminStore.findStepOrdinal(conn, runId, info.generation(), stepPath);
                if (ordinal == null) {
                    conn.rollback();
                    return false;
                }
                if (!adminStore.reopenSameGen(conn, runId, now)) {
                    conn.rollback();
                    return false;
                }
                adminStore.truncateFromOrdinal(conn, runId, info.generation(), ordinal);
                pusher = rt.varde().on(conn);
                WorkflowWaiter.enqueueDriverTask(
                    pusher, WorkflowDefinition.TOPIC_PREFIX + info.workflowName(),
                    runId, StartOptions.defaults(), now);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        } catch (SQLException e) {
            if ("23505".equals(e.getSQLState())) {
                throw new IllegalStateException("Another run already claims its business key", e);
            }
            throw new VardeException("Failed to reset run " + runId + " to step '" + stepPath + "'", e);
        }
        if (pusher != null) {
            pusher.afterCommit();
        }
        return true;
    }

    // -------------------------------------------------------------------------
    // DTOs
    // -------------------------------------------------------------------------

    public record RunInfo(
        UUID id,
        String workflowName,
        String businessKey,
        RunStatus status,
        long activation,
        int generation,
        int workflowVersion,
        @Nullable UUID parentRunId,
        @Nullable String parentStepPath,
        boolean cancelRequested,
        @Nullable String cancelReason,
        int failedActivations,
        @Nullable WorkflowError error,
        Instant createdAt,
        Instant updatedAt,
        @Nullable Instant finishedAt,
        @Nullable Instant expiresAt
    ) {}

    public record JournalEntry(
        int generation,
        String stepPath,
        int ordinal,
        EventKind kind,
        String name,
        short status,
        int attempt,
        @Nullable String valueType,
        @Nullable String contentType,
        int payloadBytes,
        @Nullable WorkflowError error,
        @Nullable Integer durationMs,
        Instant createdAt
    ) {}

    public record SignalInfo(
        long id,
        String signalName,
        @Nullable String dedupKey,
        String contentType,
        int payloadBytes,
        Instant receivedAt,
        @Nullable Instant consumedAt,
        @Nullable String consumedStepPath
    ) {}

    public record StateEntry(
        String stateKey,
        String contentType,
        int payloadBytes,
        Instant updatedAt
    ) {}

    public record RunQuery(
        @Nullable String workflowName,
        @Nullable String businessKey,
        @Nullable String businessKeyPrefix,
        @Nullable UUID parentRunId,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Set<RunStatus> statuses,
        int limit,
        int offset
    ) {
        public RunQuery {
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be >= 0");
            }
        }

        public static RunQuery all() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private @Nullable String workflowName;
            private @Nullable String businessKey;
            private @Nullable String businessKeyPrefix;
            private @Nullable UUID parentRunId;
            private @Nullable Instant createdAfter;
            private @Nullable Instant createdBefore;
            private @Nullable EnumSet<RunStatus> statuses;
            private int limit = 50;
            private int offset = 0;

            private Builder() {}

            public Builder workflowName(@Nullable String workflowName) {
                this.workflowName = workflowName;
                return this;
            }

            public Builder businessKey(@Nullable String businessKey) {
                this.businessKey = businessKey;
                return this;
            }

            public Builder businessKeyPrefix(@Nullable String businessKeyPrefix) {
                this.businessKeyPrefix = businessKeyPrefix;
                return this;
            }

            public Builder parentRunId(@Nullable UUID parentRunId) {
                this.parentRunId = parentRunId;
                return this;
            }

            public Builder createdAfter(@Nullable Instant createdAfter) {
                this.createdAfter = createdAfter;
                return this;
            }

            public Builder createdBefore(@Nullable Instant createdBefore) {
                this.createdBefore = createdBefore;
                return this;
            }

            public Builder statuses(java.util.Collection<RunStatus> statuses) {
                Objects.requireNonNull(statuses, "statuses");
                for (RunStatus status : statuses) {
                    status(status);
                }
                return this;
            }

            public Builder status(RunStatus... statuses) {
                Objects.requireNonNull(statuses, "statuses");
                for (RunStatus status : statuses) {
                    Objects.requireNonNull(status, "status");
                    if (this.statuses == null) {
                        this.statuses = EnumSet.of(status);
                    } else {
                        this.statuses.add(status);
                    }
                }
                return this;
            }

            public Builder limit(int limit) {
                this.limit = limit;
                return this;
            }

            public Builder offset(int offset) {
                this.offset = offset;
                return this;
            }

            public RunQuery build() {
                return new RunQuery(workflowName, businessKey, businessKeyPrefix, parentRunId,
                    createdAfter, createdBefore, statuses == null ? null : Set.copyOf(statuses), limit, offset);
            }
        }
    }
}
