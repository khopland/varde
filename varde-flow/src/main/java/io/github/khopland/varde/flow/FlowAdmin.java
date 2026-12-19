package io.github.khopland.varde.flow;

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

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Operator API for inspecting and managing durable workflow runs, obtained via {@link VardeFlows#admin()}.
 */
public final class FlowAdmin {

    private static final String UNIQUE_VIOLATION = "23505";

    private final VardeFlows flows;
    private final @Nullable Duration queryTimeout;

    FlowAdmin(VardeFlows flows) {
        this(flows, null);
    }

    private FlowAdmin(VardeFlows flows, @Nullable Duration queryTimeout) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.queryTimeout = queryTimeout;
    }

    /**
     * This API with a limit on how long each of its statements may run, rounded up to whole seconds; one
     * that takes longer fails with a {@link VardeException}. For callers that shouldn't wait on a slow
     * query, or keep the database busy with it, such as a dashboard.
     */
    public FlowAdmin withQueryTimeout(Duration timeout) {
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("A query timeout must be positive, not " + timeout);
        }
        return new FlowAdmin(flows, timeout);
    }

    private FlowAdminStore store() {
        FlowStore store = flows.runtime().flowStore();
        return new FlowAdminStore(queryTimeout == null ? store : store.withQueryTimeout(queryTimeout));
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

    /** Names of all workflows currently registered on this {@link VardeFlows} instance. */
    public List<String> registeredWorkflows() {
        return flows.registeredWorkflowNames();
    }

    /** Full metadata of run {@code runId}, or empty if missing. */
    public Optional<RunInfo> run(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        try {
            return Optional.ofNullable(store().readRunInfo(runId));
        } catch (SQLException e) {
            throw new VardeException("Failed to read run " + runId, e);
        }
    }

    /** Lists runs matching {@code query}, newest first. */
    public List<RunInfo> runs(RunQuery query) {
        Objects.requireNonNull(query, "query");
        try {
            return store().listRuns(query);
        } catch (SQLException e) {
            throw new VardeException("Failed to list workflow runs", e);
        }
    }

    /** Counts runs matching {@code query} (ignoring {@code limit} and {@code offset}). */
    public long countRuns(RunQuery query) {
        Objects.requireNonNull(query, "query");
        try {
            return store().countRuns(query);
        } catch (SQLException e) {
            throw new VardeException("Failed to count workflow runs", e);
        }
    }

    /**
     * Counts runs grouped by {@link RunStatus}, optionally filtered to a single {@code workflowName}
     * ({@code null} for all workflows).
     */
    public Map<RunStatus, Long> statusCounts(@Nullable String workflowName) {
        try {
            return store().statusCounts(workflowName);
        } catch (SQLException e) {
            throw new VardeException("Failed to count workflow runs by status", e);
        }
    }

    /** Journal entries of {@code runId} for its current generation, ordered by branch path and sequence number. */
    public List<JournalEntry> journal(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        try {
            FlowAdminStore store = store();
            RunInfo info = store.readRunInfo(runId);
            if (info == null) {
                return List.of();
            }
            return store.readJournal(runId, info.generation(), Integer.MAX_VALUE);
        } catch (SQLException e) {
            throw new VardeException("Failed to read journal of run " + runId, e);
        }
    }

    /** Journal entries of {@code runId} for {@code generation}, ordered by branch path and sequence number. */
    public List<JournalEntry> journal(UUID runId, int generation) {
        return journal(runId, generation, Integer.MAX_VALUE);
    }

    /** The first {@code limit} of {@link #journal(UUID, int)}. */
    public List<JournalEntry> journal(UUID runId, int generation, int limit) {
        Objects.requireNonNull(runId, "runId");
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be >= 0");
        }
        checkLimit(limit);
        try {
            return store().readJournal(runId, generation, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read journal of run " + runId + " generation " + generation, e);
        }
    }

    /** Signals sent to {@code runId} (pending and consumed), oldest first. */
    public List<SignalInfo> signals(UUID runId) {
        return signals(runId, Integer.MAX_VALUE);
    }

    /** The first {@code limit} of {@link #signals(UUID)}. */
    public List<SignalInfo> signals(UUID runId, int limit) {
        Objects.requireNonNull(runId, "runId");
        checkLimit(limit);
        try {
            return store().readSignals(runId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read signals of run " + runId, e);
        }
    }

    /** Live state entries currently published on {@code runId}. */
    public List<StateEntry> state(UUID runId) {
        return state(runId, Integer.MAX_VALUE);
    }

    /** The first {@code limit} of {@link #state(UUID)}, by key. */
    public List<StateEntry> state(UUID runId, int limit) {
        Objects.requireNonNull(runId, "runId");
        checkLimit(limit);
        try {
            return store().readStateEntries(runId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read state of run " + runId, e);
        }
    }

    /** Direct child runs of {@code parentRunId}, oldest first. */
    public List<RunInfo> children(UUID parentRunId) {
        return children(parentRunId, Integer.MAX_VALUE);
    }

    /** The first {@code limit} of {@link #children(UUID)}. */
    public List<RunInfo> children(UUID parentRunId, int limit) {
        Objects.requireNonNull(parentRunId, "parentRunId");
        checkLimit(limit);
        try {
            return store().readChildren(parentRunId, limit);
        } catch (SQLException e) {
            throw new VardeException("Failed to read children of run " + parentRunId, e);
        }
    }

    // -------------------------------------------------------------------------
    // Lifecycle & recovery actions
    // -------------------------------------------------------------------------

    /** Requests cancellation of run {@code runId}, as {@link VardeFlows#cancel(UUID, String)} does. */
    public boolean cancel(UUID runId, @Nullable String reason) {
        return flows.cancel(queryTimeout, runId, reason);
    }

    /** Immediately terminates an open run without running compensations. */
    public boolean terminate(UUID runId) {
        return terminate(runId, null);
    }

    /**
     * Immediately terminates an open run with {@code reason}, incrementing its activation fence so any in-flight
     * activation cannot record further progress, cancelling pending driver tasks, and waking {@link RunHandle#await}.
     *
     * @return {@code true} if the run was open and terminated, {@code false} if already terminal or missing
     */
    public boolean terminate(UUID runId, @Nullable String reason) {
        Objects.requireNonNull(runId, "runId");
        return flows.inAdminTransaction(queryTimeout, "terminate run " + runId, (rt, conn, pusher) -> {
            FlowStore store = rt.flowStore();
            FlowAdminStore admin = new FlowAdminStore(store);
            FlowStore.RunState run = store.runState(conn, runId);
            if (run == null || run.status().isTerminal()) {
                return false;
            }
            WorkflowDefinition<?, ?> def = flows.definitionByName(run.workflow());
            Instant now = rt.now();
            Instant expiresAt = now.plus(def != null ? def.options().retention() : WorkflowOptions.DEFAULT_RETENTION);
            FlowStore.FinishResult result = admin.terminate(conn, runId, reason, now, expiresAt);
            if (!result.finished()) {
                return false;
            }
            if (def != null && rt.varde() != null) {
                rt.varde().on(conn).cancelPending(def.topicName(), runId.toString());
            }
            for (FlowStore.RunRef child : store.propagateCancel(conn, runId, reason, now)) {
                WorkflowDefinition<?, ?> childDef = flows.definitionByName(child.workflow());
                if (childDef != null) {
                    pusher.push(childDef.wakeUp(child.id()).build());
                }
            }
            FlowStore.ParentRef parent = result.parent();
            if (parent != null && !parent.status().isTerminal()
                && parent.status() != RunStatus.STUCK && parent.status() != RunStatus.COMPENSATION_FAILED) {
                WorkflowDefinition<?, ?> parentDef = flows.definitionByName(parent.workflow());
                if (parentDef != null) {
                    pusher.push(parentDef.wakeUp(parent.id()).build());
                }
            }
            return true;
        });
    }

    /**
     * Resumes a {@link RunStatus#STUCK} or {@link RunStatus#COMPENSATION_FAILED} run after a fix has been deployed.
     * Clears the recorded error, resets {@code failed_activations}, and schedules an immediate activation.
     *
     * @return {@code true} if the run was stuck or compensation-failed and is now queued to resume
     */
    public boolean revive(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        return flows.inAdminTransaction(queryTimeout, "revive run " + runId, (rt, conn, pusher) -> {
            FlowStore store = rt.flowStore();
            FlowAdminStore admin = new FlowAdminStore(store);
            FlowStore.RunState run = store.runState(conn, runId);
            if (run == null || (run.status() != RunStatus.STUCK && run.status() != RunStatus.COMPENSATION_FAILED)) {
                return false;
            }
            WorkflowDefinition<?, ?> def = requireRegistered(run.workflow(), runId);
            RunStatus target = run.status() == RunStatus.COMPENSATION_FAILED
                ? RunStatus.COMPENSATING
                : RunStatus.RUNNING;
            if (!admin.revive(conn, runId, run.status(), target, rt.now())) {
                return false;
            }
            pusher.push(def.wakeUp(runId).build());
            return true;
        });
    }

    /**
     * Re-opens a {@link RunStatus#FAILED}, {@link RunStatus#CANCELLED}, or {@link RunStatus#TERMINATED} run while
     * keeping its journal intact, so it replays completed steps and retries from where it stopped. If the run had
     * compensated, what its compensations undid is not done again; use {@link #resetToSeq} or
     * {@link #rerunFromStart} for that. If it fails again, all its compensations run again.
     *
     * @return {@code true} if the run was re-opened, {@code false} if missing or not in a retryable terminal status
     * @throws IllegalStateException if another open run already claims the same {@code (workflow, businessKey)}
     */
    public boolean retryFromFailure(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        return flows.inAdminTransaction(queryTimeout, "retry run " + runId, (rt, conn, pusher) -> {
            FlowStore store = rt.flowStore();
            FlowAdminStore admin = new FlowAdminStore(store);
            RunInfo run = admin.readRunInfo(conn, runId);
            if (run == null || !isRetryable(run.status())) {
                return false;
            }
            WorkflowDefinition<?, ?> def = requireRegistered(run.workflowName(), runId);
            try {
                if (!admin.reopen(conn, runId, false, rt.now())) {
                    return false;
                }
            } catch (SQLException e) {
                if (UNIQUE_VIOLATION.equals(e.getSQLState())) {
                    throw new IllegalStateException("Cannot retry run " + runId
                        + ": another open run already claims its business key", e);
                }
                throw e;
            }
            admin.clearCompensationJournal(conn, runId, run.generation());
            pusher.push(def.wakeUp(runId).build());
            return true;
        });
    }

    /**
     * Re-runs a {@link RunStatus#FAILED}, {@link RunStatus#CANCELLED}, {@link RunStatus#TERMINATED}, or
     * {@link RunStatus#STUCK} run from the beginning under a new {@code generation}, preserving earlier generations'
     * journal entries for audit while clearing live {@code flow_state}.
     *
     * @return {@code true} if the run was restarted, {@code false} if missing or not restartable
     * @throws IllegalStateException if another open run already claims the same {@code (workflow, businessKey)}
     */
    public boolean rerunFromStart(UUID runId) {
        Objects.requireNonNull(runId, "runId");
        return flows.inAdminTransaction(queryTimeout, "rerun from start " + runId, (rt, conn, pusher) -> {
            FlowStore store = rt.flowStore();
            FlowAdminStore admin = new FlowAdminStore(store);
            FlowStore.RunState run = store.runState(conn, runId);
            if (run == null || (!isRetryable(run.status()) && run.status() != RunStatus.STUCK)) {
                return false;
            }
            WorkflowDefinition<?, ?> def = requireRegistered(run.workflow(), runId);
            try {
                if (!admin.reopen(conn, runId, true, rt.now())) {
                    return false;
                }
            } catch (SQLException e) {
                if (UNIQUE_VIOLATION.equals(e.getSQLState())) {
                    throw new IllegalStateException("Cannot rerun run " + runId
                        + ": another open run already claims its business key", e);
                }
                throw e;
            }
            admin.clearAllState(conn, runId);
            pusher.push(def.wakeUp(runId).build());
            return true;
        });
    }

    /**
     * Truncates a {@link RunStatus#FAILED}, {@link RunStatus#STUCK}, {@link RunStatus#CANCELLED}, or
     * {@link RunStatus#TERMINATED} run's current-generation journal after {@code upToSeq} (keeping entries
     * {@code 1..upToSeq}, or none when {@code upToSeq == 0}), un-consumes signals consumed after {@code upToSeq},
     * re-opens the run, and schedules an activation. Parallel blocks after {@code upToSeq} go with their branches, and
     * so does the record of which compensations ran.
     *
     * <p>Published state that only removed entries set is cleared. State that a kept entry also set keeps its latest
     * value until the workflow publishes it again.
     *
     * @param upToSeq the last root journal sequence number to keep ({@code >= 0})
     * @return {@code true} if the run was reset and scheduled, {@code false} if missing or not resettable
     * @throws IllegalStateException if another open run already claims the same {@code (workflow, businessKey)}
     */
    public boolean resetToSeq(UUID runId, int upToSeq) {
        Objects.requireNonNull(runId, "runId");
        if (upToSeq < 0) {
            throw new IllegalArgumentException("upToSeq must be >= 0");
        }
        return flows.inAdminTransaction(queryTimeout, "reset run " + runId + " to seq " + upToSeq, (rt, conn, pusher) -> {
            FlowStore store = rt.flowStore();
            FlowAdminStore admin = new FlowAdminStore(store);
            RunInfo info = admin.readRunInfo(conn, runId);
            if (info == null || (!isRetryable(info.status()) && info.status() != RunStatus.STUCK)) {
                return false;
            }
            WorkflowDefinition<?, ?> def = requireRegistered(info.workflowName(), runId);
            try {
                if (!admin.reopen(conn, runId, false, rt.now())) {
                    return false;
                }
            } catch (SQLException e) {
                if (UNIQUE_VIOLATION.equals(e.getSQLState())) {
                    throw new IllegalStateException("Cannot reset run " + runId
                        + ": another open run already claims its business key", e);
                }
                throw e;
            }
            admin.truncateEventsAfter(conn, runId, info.generation(), upToSeq);
            admin.unconsumeSignalsAfter(conn, runId, info.generation(), upToSeq);
            pusher.push(def.wakeUp(runId).build());
            return true;
        });
    }

    private static boolean isRetryable(RunStatus status) {
        return status == RunStatus.FAILED || status == RunStatus.CANCELLED || status == RunStatus.TERMINATED;
    }

    private WorkflowDefinition<?, ?> requireRegistered(String workflowName, UUID runId) {
        WorkflowDefinition<?, ?> def = flows.definitionByName(workflowName);
        if (def == null) {
            throw new IllegalArgumentException("Run " + runId + " belongs to workflow '" + workflowName
                + "', which is not registered with this VardeFlows");
        }
        return def;
    }

    // -------------------------------------------------------------------------
    // Public DTOs
    // -------------------------------------------------------------------------

    /** Full metadata of a workflow run from {@code varde.flow_run}. */
    public record RunInfo(
        UUID id,
        String workflowName,
        String businessKey,
        RunStatus status,
        long activation,
        int generation,
        int workflowVersion,
        @Nullable UUID parentRunId,
        @Nullable String parentBranchPath,
        @Nullable Integer parentSeq,
        boolean cancelRequested,
        @Nullable String cancelReason,
        int failedActivations,
        @Nullable FlowError error,
        Instant createdAt,
        Instant updatedAt,
        @Nullable Instant finishedAt,
        @Nullable Instant expiresAt
    ) {}

    /** A recorded journal entry from {@code varde.flow_event}. */
    public record JournalEntry(
        int generation,
        String branchPath,
        int seq,
        EventKind kind,
        String name,
        short status,
        int attempt,
        @Nullable String valueType,
        @Nullable String contentType,
        int payloadBytes,
        @Nullable FlowError error,
        @Nullable Integer durationMs,
        Instant createdAt
    ) {}

    /** A signal in {@code varde.flow_signal}. */
    public record SignalInfo(
        long id,
        String signalName,
        @Nullable String dedupKey,
        String contentType,
        int payloadBytes,
        Instant receivedAt,
        @Nullable Instant consumedAt,
        @Nullable Integer consumedSeq
    ) {}

    /** A live state entry in {@code varde.flow_state}. */
    public record StateEntry(
        String stateKey,
        String contentType,
        int payloadBytes,
        Instant updatedAt
    ) {}

    /** Filter and pagination parameters for {@link #runs(RunQuery)} and {@link #countRuns(RunQuery)}. */
    public record RunQuery(
        @Nullable String workflowName,
        Set<RunStatus> statuses,
        @Nullable String businessKey,
        @Nullable String businessKeyPrefix,
        @Nullable UUID parentRunId,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        int limit,
        int offset
    ) {
        public static final int DEFAULT_LIMIT = 50;
        public static final int MAX_LIMIT = 1_000;

        public RunQuery {
            statuses = statuses.isEmpty() ? Set.of() : Set.copyOf(statuses);
            if (limit < 1 || limit > MAX_LIMIT) {
                throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT);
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
            private final EnumSet<RunStatus> statuses = EnumSet.noneOf(RunStatus.class);
            private @Nullable String businessKey;
            private @Nullable String businessKeyPrefix;
            private @Nullable UUID parentRunId;
            private @Nullable Instant createdAfter;
            private @Nullable Instant createdBefore;
            private int limit = DEFAULT_LIMIT;
            private int offset = 0;

            private Builder() {}

            public Builder workflowName(@Nullable String workflowName) {
                this.workflowName = workflowName;
                return this;
            }

            public Builder status(RunStatus... statuses) {
                for (RunStatus s : statuses) {
                    this.statuses.add(Objects.requireNonNull(s, "status"));
                }
                return this;
            }

            public Builder statuses(Set<RunStatus> statuses) {
                this.statuses.clear();
                this.statuses.addAll(Objects.requireNonNull(statuses, "statuses"));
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

            public Builder limit(int limit) {
                this.limit = limit;
                return this;
            }

            public Builder offset(int offset) {
                this.offset = offset;
                return this;
            }

            public RunQuery build() {
                return new RunQuery(workflowName, statuses, businessKey, businessKeyPrefix, parentRunId,
                    createdAfter, createdBefore, limit, offset);
            }
        }
    }
}
