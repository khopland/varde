package io.github.khopland.varde.workflow;

import static java.util.stream.Collectors.toMap;

import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.RunStore.Found;
import io.github.khopland.varde.workflow.Values.Stored;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Looks into runs and changes them, for operators. */
@Experimental
public final class WorkflowAdmin {

    private final VardeWorkflows workflows;
    private final @Nullable Duration queryTimeout;
    private final @Nullable String who;

    WorkflowAdmin(VardeWorkflows workflows, @Nullable Duration queryTimeout) {
        this(workflows, queryTimeout, null);
    }

    private WorkflowAdmin(VardeWorkflows workflows, @Nullable Duration queryTimeout, @Nullable String who) {
        this.workflows = workflows;
        this.queryTimeout = queryTimeout;
        this.who = who;
    }

    public WorkflowAdmin withQueryTimeout(Duration timeout) {
        return new WorkflowAdmin(workflows, Checks.positive(timeout, "timeout"), who);
    }

    /** Attributes subsequent operator actions (such as forks and patches) to {@code name} in audit history. */
    public WorkflowAdmin by(String name) {
        return new WorkflowAdmin(workflows, queryTimeout, Checks.notBlank(name, "name"));
    }

    private RunStore store() {
        RunStore store = workflows.engine().store;
        return queryTimeout == null ? store : store.withQueryTimeout(queryTimeout);
    }

    // ---- looking ----

    public List<String> registeredWorkflows() {
        return workflows.definitions().keySet().stream().sorted().toList();
    }

    /** The steps of a workflow that this node has registered. Empty for one that is a plain method. */
    public Optional<List<StepDescriptor>> stepGraph(String workflowName) {
        return Optional.ofNullable(workflows.definitions().get(workflowName)).map(known -> known.workflow().stepGraph());
    }

    public Optional<RunInfo> run(UUID runId) {
        return Optional.ofNullable(store().find(runId)).map(Found::info);
    }

    /** Runs that match, the newest first. */
    public List<RunInfo> runs(RunQuery query) {
        return store().list(query);
    }

    /** How many runs match, without the limit and offset of the query. */
    public long countRuns(RunQuery query) {
        return store().count(query).values().stream().flatMap(counts -> counts.values().stream()).mapToLong(Long::longValue).sum();
    }

    /** How many runs there are in each status, for each workflow that has runs. */
    public Map<String, Map<RunStatus, Long>> statusCounts() {
        return store().count(RunQuery.all());
    }

    public List<RunInfo> children(UUID parentRunId) {
        return runs(RunQuery.all().parentRunId(parentRunId).page(Integer.MAX_VALUE, 0));
    }

    /** What a run has done, received and published in its current generation. */
    public Optional<RunDetails> details(UUID runId) {
        return details(store(), runId);
    }

    static Optional<RunDetails> details(RunStore store, UUID runId) {
        Found found = store.find(runId);
        List<RunRow> runs = store.load(List.of(runId));
        if (found == null || runs.isEmpty()) {
            return Optional.empty();
        }
        List<Entry> all = runs.getFirst().journal().entries();
        Map<String, Entry> waits = all.stream().filter(e -> !e.isSignal() && e.ref() != null)
            .collect(toMap(e -> String.valueOf(e.ref()), e -> e, (first, _) -> first));
        Map<String, String> starts = all.stream().filter(e -> e.kind() == EventKind.CHILD_START)
            .collect(toMap(e -> Journal.childPath(e.text()), Entry::path, (first, _) -> first));
        List<JournalEntry> journal = new ArrayList<>();
        List<SignalInfo> signals = new ArrayList<>();
        List<StateEntry> state = new ArrayList<>();
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("input", runs.getFirst().input.bytes());
        if (found.output() != null) {
            payloads.put("output", found.output().bytes());
        }
        for (Entry entry : all) {
            Stored value = entry.value();
            String contentType = value == null ? null : value.contentType();
            int size = value == null ? 0 : value.bytes().length;
            String key;
            if (entry.isSignal()) {
                Entry wait = waits.get(entry.path());
                key = "signal/" + Journal.taskOf(entry);
                signals.add(new SignalInfo(Journal.taskOf(entry), String.valueOf(entry.name()), entry.ref(), contentType, size,
                    entry.at(), wait == null ? null : wait.at(), wait == null ? null : wait.path()));
            } else if (entry.isState()) {
                key = "state/" + Journal.stateOf(entry);
                if (value != null) {
                    state.add(new StateEntry(Journal.stateOf(entry), contentType, size, entry.at()));
                }
            } else {
                String path = shownPath(entry, starts);
                key = "step/" + path;
                if (path.indexOf(Journal.VALUE) < 0) {
                    String name = entry.name() != null && entry.source() == null ? entry.name()
                        : path.substring(path.lastIndexOf('/') + 1);
                    journal.add(new JournalEntry(path, entry.kind(), name, entry.status(), value == null ? null : value.type(),
                        contentType, size, entry.durationMs(), entry.at(), entry.source()));
                }
            }
            if (value != null && entry.kind() != EventKind.CHILD_START) {
                payloads.put(key, value.bytes());
            }
        }
        return Optional.of(new RunDetails(found.info(), journal, signals, state, payloads));
    }

    /** A run's input and journal as text, to check in a test that new code fits it: see {@link WorkflowTester#replay}. */
    public Optional<RunSnapshot> snapshot(UUID runId) {
        List<RunRow> runs = store().load(List.of(runId));
        return runs.isEmpty() ? Optional.empty() : Optional.of(RunSnapshot.of(runs.getFirst()));
    }

    /**
     * Exports a self-contained, redacted {@link ReproBundle} for this workflow run (including input, output, journal
     * entries, waiting messages, and DB clock snapshot), ready for local JUnit replay with {@link WorkflowRepro}.
     */
    public Optional<ReproBundle> exportRepro(UUID runId) {
        return exportRepro(runId, ReproOptions.defaults());
    }

    /** Exports a {@link ReproBundle} for this workflow run with the given redaction and inclusion options. */
    public Optional<ReproBundle> exportRepro(UUID runId, ReproOptions options) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(options, "options");
        Found found = store().find(runId);
        if (found == null) {
            return Optional.empty();
        }
        List<RunRow> runs = store().load(found.info().workflowName(), List.of(runId));
        if (runs.isEmpty()) {
            return Optional.empty();
        }
        RunRow run = runs.getFirst();
        Instant dbClock = workflows.engine().now();
        List<String> redactedPaths = new ArrayList<>();
        ReproBundle.StoredValue input = ReproBundle.StoredValue.fromBytes(
            run.input.type(), run.input.contentType(), run.input.bytes(), "$.workflow.input", options, redactedPaths);
        ReproBundle.StoredValue output = found.output() == null ? null : ReproBundle.StoredValue.fromBytes(
            found.output().type(), found.output().contentType(), found.output().bytes(), "$.workflow.output", options, redactedPaths);
        List<Entry> all = run.journal().entries();
        List<ReproBundle.JournalEntryData> journal = new ArrayList<>(all.size());
        for (int i = 0; i < all.size(); i++) {
            journal.add(toEntryData(all.get(i), "$.workflow.journal[" + i + "].value", options, redactedPaths));
        }
        List<ReproBundle.WaitingMessageData> waiting = new ArrayList<>(run.waiting.size());
        for (int i = 0; i < run.waiting.size(); i++) {
            RunRow.Waiting msg = run.waiting.get(i);
            List<Entry> decoded = msg.payload().length == 0 ? List.of() : Journal.decode(msg.payload());
            List<ReproBundle.JournalEntryData> entries = new ArrayList<>(decoded.size());
            for (int j = 0; j < decoded.size(); j++) {
                entries.add(toEntryData(decoded.get(j),
                    "$.workflow.waitingMessages[" + i + "].entries[" + j + "].value", options, redactedPaths));
            }
            waiting.add(new ReproBundle.WaitingMessageData(msg.task(), msg.createdAt(), entries));
        }
        ReproBundle.ErrorData error = run.error == null ? null
            : new ReproBundle.ErrorData(run.error.type(), run.error.message(), run.error.stackTrace());
        ReproBundle.WorkflowData workflowData = new ReproBundle.WorkflowData(
            run.id, run.workflow, run.key, run.status.name(), run.revision, run.generation, run.version,
            run.parent, run.parentWorkflow, run.startsAt, found.info().createdAt(), found.info().updatedAt(),
            run.cancelRequested, run.cancelReason, error, input, output, journal, waiting,
            options.redactor().redactHeaders("$.workflow.headers", run.headers, redactedPaths)
        );
        return Optional.of(new ReproBundle(
            ReproBundle.CURRENT_VERSION, ReproBundle.Kind.WORKFLOW, Instant.now(), dbClock,
            new ReproBundle.RedactionInfo(options.redactor().profile(), redactedPaths), null, workflowData
        ));
    }

    private static ReproBundle.JournalEntryData toEntryData(
        Entry entry, String valuePath, ReproOptions options, List<String> redactedPaths
    ) {
        Stored v = entry.value();
        ReproBundle.StoredValue stored = v == null ? null
            : ReproBundle.StoredValue.fromBytes(v.type(), v.contentType(), v.bytes(), valuePath, options, redactedPaths);
        return new ReproBundle.JournalEntryData(
            entry.path(), entry.kind().name(), entry.status().name(), entry.at(), entry.durationMs(),
            entry.name(), entry.ref(), stored
        );
    }

    /**
     * Goes through a run's journal with the code that this node has, without executing a step: where the run would go on,
     * and whether the code fits it. Empty if there is no such run, or this node does not have its workflow.
     */
    public Optional<ReplayResult> replay(UUID runId) {
        return snapshot(runId).flatMap(snapshot -> Optional.ofNullable(workflows.definitions().get(snapshot.workflowName()))
            .map(definition -> Replay.of(definition, workflows.engine().values(), snapshot)));
    }

    /**
     * The names of the signals that the steps of a workflow wait for, if this node has the workflow. Of one that is a plain
     * method, those that a run has waited for on this node, also in a {@link #replay}.
     */
    public Optional<List<String>> signalNames(String workflowName) {
        return Optional.ofNullable(workflows.definitions().get(workflowName))
            .map(definition -> List.copyOf(definition.workflow().signals().keySet()));
    }

    /**
     * Sends a signal by its name, as {@link WorkflowOperations#signal(UUID, Class, Object, String)} does with its class: for
     * an operator who has the payload as bytes, which the codec of the signal's class reads. {@code payload} may be null.
     *
     * @throws IllegalArgumentException if no step of the run's workflow waits for this signal, or the codec cannot read the
     *     payload
     */
    @SuppressWarnings("unchecked")
    public SignalDelivery signal(UUID runId, String signalName, byte @Nullable [] payload, @Nullable String dedupKey) {
        Checks.notBlank(signalName, "signalName");
        RunInfo run = run(runId).orElse(null);
        if (run == null) {
            return SignalDelivery.NOT_FOUND;
        }
        WorkflowDefinition<?, ?> definition = workflows.definitions().get(run.workflowName());
        if (definition != null && definition.workflow().method() != null) {
            replay(runId); // which gets to what the run waits for
        }
        Map<String, Class<?>> signals = definition == null ? Map.of() : definition.workflow().signals();
        Class<Object> type = (Class<Object>) signals.get(signalName);
        if (type == null) {
            throw new IllegalArgumentException("No step of workflow '" + run.workflowName() + "' waits for signal '" + signalName
                + "'" + (signals.isEmpty() ? "" : "; its steps wait for " + String.join(", ", signals.keySet())));
        }
        Object value;
        try {
            value = payload == null ? null : workflows.engine().values().read("signal '" + signalName + "'", payload, type);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("The payload is not a " + type.getName() + ": " + e.getMessage(), e);
        }
        return workflows.signal(runId, type, value, dedupKey == null || dedupKey.isBlank() ? null : dedupKey);
    }

    /** A child has one path in the workflow, but several in the journal. */
    private static String shownPath(Entry entry, Map<String, String> starts) {
        String path = entry.kind() == EventKind.CHILD_DONE ? starts.getOrDefault(entry.path(), entry.path())
            : entry.kind() == EventKind.COMPENSATION ? entry.path().substring(1) : entry.path();
        return path.endsWith("/start") ? path.substring(0, path.length() - "/start".length()) : path;
    }

    // ---- changing ----

    /** Asks a run to stop, see {@link WorkflowOperations#cancel(UUID, String)}. */
    public boolean cancel(UUID runId, @Nullable String reason) {
        return workflows.cancel(runId, reason);
    }

    /** Ends a run at once. It undoes nothing, but its children are cancelled. */
    public boolean terminate(UUID runId, @Nullable String reason) {
        Engine engine = workflows.engine();
        return change(runId, RunStatus::isOpen, (run, messages) -> {
            run.status = RunStatus.TERMINATED;
            run.cancelRequested = true;
            run.cancelReason = reason != null ? reason : run.cancelReason;
            messages.addAll(engine.cancelChildren(run));
            if (run.parent != null && run.parentWorkflow != null) {
                messages.add(new Message(run.parentWorkflow, run.parent, Activation.result(run.id,
                    new RunOutcome.Terminated<>(run.cancelReason), engine.now())));
            }
        });
    }

    /** Continues a run that is {@link RunStatus#STUCK} or {@link RunStatus#COMPENSATION_FAILED}. */
    public boolean revive(UUID runId) {
        return change(runId, status -> status == RunStatus.STUCK || status == RunStatus.COMPENSATION_FAILED, (run, messages) -> {
            run.status = run.status == RunStatus.STUCK ? RunStatus.RUNNING : RunStatus.COMPENSATING;
            run.failures = 0;
            messages.add(new Message(run.workflow, run.id, null));
        });
    }

    /** Continues a failed, cancelled, terminated or stuck run at the step it ended at. Steps that it has undone run again. */
    public boolean retryFromFailure(UUID runId) {
        return reopen(runId, run -> {
            Set<String> undone = new HashSet<>();
            run.journal().entries(e -> e.kind() == EventKind.COMPENSATION)
                .forEach(e -> undone.add(e.path().substring("/comp/".length())));
            List<Entry> kept = new ArrayList<>();
            Set<String> ended = new HashSet<>(); // methods and branches that went no further than a failed step
            List<String> gone = new ArrayList<>();
            for (Entry entry : run.journal().entries()) {
                String path = entry.path();
                String in = path.substring(0, path.lastIndexOf('/') + 1);
                if (entry.kind() == EventKind.COMPENSATION) {
                    continue;
                }
                if (!entry.isLoose() && (Activation.UNCAUGHT.equals(entry.ref()) || ended.contains(in)
                        || gone.stream().anyMatch(path::startsWith))) {
                    ended.add(in);
                    gone.add(path + "/");
                } else if (!undone.contains(Journal.stepOf(entry))) {
                    kept.add(entry);
                } else if (entry.source() != null) { // its place among the steps must stay
                    kept.add(entry.with(StepStatus.PENDING, null, null));
                }
            }
            return kept;
        });
    }

    /** Continues an ended or stuck run as if it had only done what comes before this step. */
    public boolean resetToStep(UUID runId, String stepPath) {
        Checks.notBlank(stepPath, "stepPath");
        return reopen(runId, run -> {
            Set<String> kept = new HashSet<>();
            List<Entry> all = run.journal().entries();
            for (Entry entry : all) {
                String step = Journal.stepOf(entry);
                if (step.equals(stepPath) || step.startsWith(stepPath + "/") || step.startsWith(stepPath + "[")) {
                    return all.stream().filter(e -> e.isLoose() || kept.contains(e.path())).toList();
                }
                kept.add(entry.path());
            }
            return null;
        });
    }

    /** Starts an ended or stuck run over with the same input. */
    public boolean rerunFromStart(UUID runId) {
        return reopen(runId, run -> {
            List<Entry> open = run.journal().openSignals();
            run.generation++;
            return run.journal().entries(open::contains);
        });
    }

    /**
     * Dry-run of {@link #forkFromStep}: validates step overrides against codecs, checks for already-executed
     * compensations and open children, and runs {@link Replay} against the candidate journal without writing anything.
     */
    public ForkPreview previewFork(UUID sourceRunId, ForkOptions options) {
        return TimeTravelFork.previewFork(workflows, store(),
            Objects.requireNonNull(sourceRunId, "sourceRunId"), Objects.requireNonNull(options, "options"));
    }

    /**
     * Creates a new workflow run seeded with the sliced and optionally patched journal of {@code sourceRunId}.
     * The original run is left untouched. Safe on runs in any status (including {@code COMPLETED}, {@code FAILED},
     * {@code STUCK}, or {@code WAITING}).
     */
    public ForkResult forkFromStep(UUID sourceRunId, ForkOptions options) {
        return TimeTravelFork.forkFromStep(workflows, store(),
            Objects.requireNonNull(sourceRunId, "sourceRunId"), Objects.requireNonNull(options, "options"), who);
    }

    /** Dry-run of {@link #patchAndResume}, checking codecs, compensations, and replay compatibility. */
    public ForkPreview previewPatch(UUID runId, PatchOptions options) {
        return TimeTravelFork.previewPatch(workflows, store(),
            Objects.requireNonNull(runId, "runId"), Objects.requireNonNull(options, "options"));
    }

    /**
     * Rewinds a {@code STUCK} or terminal workflow run in place, optionally patching one or more step outputs or
     * the input, and resumes execution under revision fencing.
     */
    public PatchResult patchAndResume(UUID runId, PatchOptions options) {
        return TimeTravelFork.patchAndResume(workflows, store(),
            Objects.requireNonNull(runId, "runId"), Objects.requireNonNull(options, "options"), who);
    }

    /** Opens a run again with a part of its journal, or not at all if {@code selection} has none. */
    private boolean reopen(UUID runId, Function<RunRow, @Nullable List<Entry>> selection) {
        return change(runId, status -> status.isTerminal() || status == RunStatus.STUCK, (run, messages) -> {
            List<Entry> selected = selection.apply(run);
            if (selected == null) {
                return;
            }
            List<Entry> kept = new ArrayList<>(Journal.reopened(run.journal().entries(), selected));
            // The result of a child that failed may have changed since, so the run must ask for it
            Set<String> failed = new HashSet<>();
            Set<String> caught = new HashSet<>(); // by a method, which must get the same again
            kept.stream().filter(e -> e.kind() == EventKind.CHILD_START && e.source() != null)
                .forEach(e -> caught.add(Journal.childPath(e.text())));
            kept.removeIf(e -> e.kind() == EventKind.CHILD_DONE && e.status() == StepStatus.FAILED
                && (Activation.UNCAUGHT.equals(e.ref()) || !caught.contains(e.path())) && failed.add(e.path()));
            kept.replaceAll(e -> e.kind() == EventKind.CHILD_START && failed.contains(Journal.childPath(e.text()))
                ? e.with(e.status(), e.value(), Activation.FOREIGN) : e);
            run.replaceJournal(Journal.of(kept));
            run.status = RunStatus.RUNNING;
            run.failures = 0;
            run.cancelRequested = false;
            run.cancelReason = null;
            run.error = null;
            messages.add(new Message(run.workflow, run.id, null));
        });
    }

    /** Changes the run and adds the messages that follow. With the same status and no message, nothing has changed. */
    private boolean change(UUID runId, Predicate<RunStatus> possible, BiConsumer<RunRow, List<Message>> change) {
        Engine engine = workflows.engine();
        while (true) {
            List<RunRow> runs = store().load(List.of(runId));
            if (runs.isEmpty() || !possible.test(runs.getFirst().status)) {
                return false;
            }
            RunRow run = runs.getFirst();
            RunStatus before = run.status;
            List<Message> messages = new ArrayList<>();
            change.accept(run, messages);
            if (run.status == before && messages.isEmpty()) {
                return false;
            }
            Instant now = engine.now();
            try {
                store().save(new Save(run, run.journal().unsaved(), now,
                    run.status.isTerminal() ? now.plus(engine.retention(run.workflow)) : null, null, List.of(),
                    messages, List.of(), List.of()));
                if (run.status.isTerminal()) {
                    engine.finished(run);
                }
                return true;
            } catch (VardeException e) {
                String state = RunStore.sqlState(e);
                if (RunStore.KEY_TAKEN.equals(state)) {
                    throw new IllegalStateException("Another run already claims its business key", e.getCause());
                }
                if (!RunStore.FENCE_LOST.equals(state)) {
                    throw e;
                }
            }
        }
    }

    /** {@code revision} counts the changes to the run. */
    public record RunInfo(
        UUID id, String workflowName, String businessKey, RunStatus status, long revision, int generation, int workflowVersion,
        @Nullable UUID parentRunId, boolean cancelRequested, @Nullable String cancelReason, int failedActivations,
        @Nullable WorkflowError error, Instant createdAt, Instant updatedAt, @Nullable Instant finishedAt,
        @Nullable Instant expiresAt
    ) {}

    /** {@code source} is the line of code that made the step, in a workflow that is a plain method. */
    public record JournalEntry(
        String stepPath, EventKind kind, String name, StepStatus status, @Nullable String valueType,
        @Nullable String contentType, int payloadBytes, int durationMs, Instant createdAt, @Nullable String source
    ) {}

    /** {@code consumedStepPath} is the step that waited for the signal. */
    public record SignalInfo(
        long id, String signalName, @Nullable String dedupKey, @Nullable String contentType, int payloadBytes, Instant receivedAt,
        @Nullable Instant consumedAt, @Nullable String consumedStepPath
    ) {}

    /**
     * A run with everything in its row.
     *
     * @param payloads the stored bytes of {@code input}, {@code output}, {@code step/<path>}, {@code signal/<id>} and
     *                 {@code state/<key>}
     */
    public record RunDetails(
        RunInfo run, List<JournalEntry> journal, List<SignalInfo> signals, List<StateEntry> state, Map<String, byte[]> payloads
    ) {}

    public record StateEntry(String stateKey, @Nullable String contentType, int payloadBytes, Instant updatedAt) {}

    /** Thrown when an optimistic {@code expectedRevision} check or DB revision fence fails. */
    public static final class RevisionConflictException extends VardeException {
        private static final long serialVersionUID = 1L;

        public RevisionConflictException(String message) {
            super(message);
        }

        public RevisionConflictException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** How time-travel rewind handles steps whose saga compensations already ran. */
    public enum RewindCompensationPolicy {
        /** Reject rewinding past an already-compensated step (default, safest). */
        REJECT,
        /** Mark already-compensated steps as pending so they re-execute when the run resumes. */
        REEXECUTE_UNDONE
    }

    /** Replacement value for a step output or workflow input during {@link #forkFromStep} or {@link #patchAndResume}. */
    @SuppressWarnings("ArrayRecordComponent")
    public record PatchedValue(String contentType, byte @Nullable [] bytes, @Nullable String valueType) {
        public PatchedValue {
            contentType = Checks.notBlank(contentType, "contentType");
        }

        public static PatchedValue json(String json) {
            return new PatchedValue("json", Objects.requireNonNull(json, "json").getBytes(StandardCharsets.UTF_8), null);
        }

        public static PatchedValue text(String text) {
            return new PatchedValue("text", Objects.requireNonNull(text, "text").getBytes(StandardCharsets.UTF_8), null);
        }

        public static PatchedValue ofNull() {
            return new PatchedValue("null", new byte[0], null);
        }
    }

    /** Options for {@link #forkFromStep} and {@link #previewFork}. */
    public record ForkOptions(
        @Nullable String newBusinessKey,
        @Nullable String rewindToStep,
        Map<String, PatchedValue> stepOverrides,
        @Nullable PatchedValue inputOverride,
        boolean includeOpenSignals,
        @Nullable Long expectedRevision,
        RewindCompensationPolicy compensationPolicy,
        @Nullable String reason
    ) {
        public ForkOptions {
            stepOverrides = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(stepOverrides, "stepOverrides")));
            compensationPolicy = Objects.requireNonNullElse(compensationPolicy, RewindCompensationPolicy.REJECT);
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private @Nullable String newBusinessKey;
            private @Nullable String rewindToStep;
            private final Map<String, PatchedValue> stepOverrides = new LinkedHashMap<>();
            private @Nullable PatchedValue inputOverride;
            private boolean includeOpenSignals = true;
            private @Nullable Long expectedRevision;
            private RewindCompensationPolicy compensationPolicy = RewindCompensationPolicy.REJECT;
            private @Nullable String reason;

            public Builder newBusinessKey(@Nullable String newBusinessKey) { this.newBusinessKey = newBusinessKey; return this; }
            public Builder rewindToStep(@Nullable String rewindToStep) { this.rewindToStep = rewindToStep; return this; }
            public Builder overrideStep(String stepPath, PatchedValue value) {
                stepOverrides.put(Checks.notBlank(stepPath, "stepPath"), Objects.requireNonNull(value, "value"));
                return this;
            }
            public Builder stepOverrides(Map<String, PatchedValue> overrides) { stepOverrides.putAll(overrides); return this; }
            public Builder inputOverride(@Nullable PatchedValue inputOverride) { this.inputOverride = inputOverride; return this; }
            public Builder includeOpenSignals(boolean include) { this.includeOpenSignals = include; return this; }
            public Builder expectedRevision(@Nullable Long rev) { this.expectedRevision = rev; return this; }
            public Builder compensationPolicy(RewindCompensationPolicy policy) { this.compensationPolicy = policy; return this; }
            public Builder reason(@Nullable String reason) { this.reason = reason; return this; }

            public ForkOptions build() {
                return new ForkOptions(newBusinessKey, rewindToStep, stepOverrides, inputOverride,
                    includeOpenSignals, expectedRevision, compensationPolicy, reason);
            }
        }
    }

    /** Options for {@link #patchAndResume} and {@link #previewPatch}. */
    public record PatchOptions(
        @Nullable String rewindToStep,
        Map<String, PatchedValue> stepOverrides,
        @Nullable PatchedValue inputOverride,
        boolean includeOpenSignals,
        @Nullable Long expectedRevision,
        RewindCompensationPolicy compensationPolicy,
        @Nullable String reason
    ) {
        public PatchOptions {
            stepOverrides = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(stepOverrides, "stepOverrides")));
            compensationPolicy = Objects.requireNonNullElse(compensationPolicy, RewindCompensationPolicy.REJECT);
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private @Nullable String rewindToStep;
            private final Map<String, PatchedValue> stepOverrides = new LinkedHashMap<>();
            private @Nullable PatchedValue inputOverride;
            private boolean includeOpenSignals = true;
            private @Nullable Long expectedRevision;
            private RewindCompensationPolicy compensationPolicy = RewindCompensationPolicy.REJECT;
            private @Nullable String reason;

            public Builder rewindToStep(@Nullable String rewindToStep) { this.rewindToStep = rewindToStep; return this; }
            public Builder overrideStep(String stepPath, PatchedValue value) {
                stepOverrides.put(Checks.notBlank(stepPath, "stepPath"), Objects.requireNonNull(value, "value"));
                return this;
            }
            public Builder stepOverrides(Map<String, PatchedValue> overrides) { stepOverrides.putAll(overrides); return this; }
            public Builder inputOverride(@Nullable PatchedValue inputOverride) { this.inputOverride = inputOverride; return this; }
            public Builder includeOpenSignals(boolean include) { this.includeOpenSignals = include; return this; }
            public Builder expectedRevision(@Nullable Long rev) { this.expectedRevision = rev; return this; }
            public Builder compensationPolicy(RewindCompensationPolicy policy) { this.compensationPolicy = policy; return this; }
            public Builder reason(@Nullable String reason) { this.reason = reason; return this; }

            public PatchOptions build() {
                return new PatchOptions(rewindToStep, stepOverrides, inputOverride,
                    includeOpenSignals, expectedRevision, compensationPolicy, reason);
            }
        }
    }

    /** Dry-run summary returned by {@link #previewFork} and {@link #previewPatch}. */
    public record ForkPreview(
        UUID sourceRunId,
        long sourceRevision,
        String workflowName,
        String sourceBusinessKey,
        List<String> keptSteps,
        List<String> droppedSteps,
        List<String> patchedSteps,
        List<String> warnings,
        List<ReplayResult.Problem> replayProblems,
        boolean valid
    ) {
        public ForkPreview {
            keptSteps = List.copyOf(keptSteps);
            droppedSteps = List.copyOf(droppedSteps);
            patchedSteps = List.copyOf(patchedSteps);
            warnings = List.copyOf(warnings);
            replayProblems = List.copyOf(replayProblems);
        }
    }

    /** Result of {@link #forkFromStep}. */
    public record ForkResult(
        UUID runId,
        String businessKey,
        UUID sourceRunId,
        long sourceRevision,
        List<String> keptSteps,
        List<String> patchedSteps
    ) {
        public ForkResult {
            keptSteps = List.copyOf(keptSteps);
            patchedSteps = List.copyOf(patchedSteps);
        }
    }

    /** Result of {@link #patchAndResume}. */
    public record PatchResult(
        UUID runId,
        long newRevision,
        List<String> keptSteps,
        List<String> patchedSteps
    ) {
        public PatchResult {
            keptSteps = List.copyOf(keptSteps);
            patchedSteps = List.copyOf(patchedSteps);
        }
    }

    /** Which runs to find. What is null does not matter. */
    public record RunQuery(
        @Nullable String workflowName, @Nullable String businessKey, @Nullable String businessKeyPrefix,
        @Nullable UUID parentRunId, @Nullable Instant createdAfter, @Nullable Instant createdBefore,
        Set<RunStatus> statuses, int limit, int offset
    ) {
        public RunQuery {
            Checks.atLeast(1, limit, "limit");
            Checks.atLeast(0, offset, "offset");
        }

        /** The 50 newest runs. The methods return a query for some of them, or for another page. */
        public static RunQuery all() {
            return new RunQuery(null, null, null, null, null, null, Set.of(), 50, 0);
        }

        public RunQuery workflowName(@Nullable String name) {
            return new RunQuery(name, businessKey, businessKeyPrefix, parentRunId, createdAfter, createdBefore,
                statuses, limit, offset);
        }

        public RunQuery businessKey(@Nullable String key) {
            return new RunQuery(workflowName, key, businessKeyPrefix, parentRunId, createdAfter, createdBefore,
                statuses, limit, offset);
        }

        public RunQuery businessKeyPrefix(@Nullable String prefix) {
            return new RunQuery(workflowName, businessKey, prefix, parentRunId, createdAfter, createdBefore,
                statuses, limit, offset);
        }

        public RunQuery parentRunId(@Nullable UUID parent) {
            return new RunQuery(workflowName, businessKey, businessKeyPrefix, parent, createdAfter, createdBefore,
                statuses, limit, offset);
        }

        public RunQuery created(@Nullable Instant from, @Nullable Instant to) {
            return new RunQuery(workflowName, businessKey, businessKeyPrefix, parentRunId, from, to,
                statuses, limit, offset);
        }

        public RunQuery statuses(Collection<RunStatus> any) {
            return new RunQuery(workflowName, businessKey, businessKeyPrefix, parentRunId, createdAfter, createdBefore,
                Set.copyOf(any), limit, offset);
        }

        public RunQuery page(int most, int skip) {
            return new RunQuery(workflowName, businessKey, businessKeyPrefix, parentRunId, createdAfter, createdBefore,
                statuses, most, skip);
        }
    }
}
