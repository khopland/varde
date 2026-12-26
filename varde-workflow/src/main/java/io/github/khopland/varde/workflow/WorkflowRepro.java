package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import java.lang.reflect.Type;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Replays a production workflow {@link ReproBundle} locally in a JUnit test—executing the real workflow code from a
 * chosen step (by default the failing or stuck step) while serving all earlier steps from the production journal, with
 * zero external calls and a frozen clock.
 *
 * <pre>{@code
 * var bundle = ReproBundle.fromResource("repro/order-42.varde-repro.json");
 * var result = WorkflowRepro.of(new OrderFlow(mockCustomers, realPayments, mockOrders), codecs)
 *     .fromFailure()
 *     .stopAfter("charge")
 *     .replay(bundle);
 * }</pre>
 */
@Experimental
public final class WorkflowRepro<I, O> {

    private static final int MOST = 10_000;

    private enum Mode {
        FROM_FAILURE,
        FROM_STEP,
        RESUME
    }

    private final WorkflowDefinition<I, O> definition;
    private final PayloadCodecs codecs;
    private Mode mode = Mode.FROM_FAILURE;
    private @Nullable String fromStepPath;
    private @Nullable String stopAfterStep;
    private boolean includeWaitingMessages;
    private boolean inputOverridden;
    private @Nullable I inputOverride;
    private @Nullable Instant clockOverride;
    private final Map<String, @Nullable Object> stepOverrides = new LinkedHashMap<>();
    private final Map<String, Function<@Nullable Object, @Nullable Object>> children = new HashMap<>();
    private final List<PendingSignal> extraSignals = new ArrayList<>();
    private final Map<String, Class<?>> aliases = new HashMap<>();

    private record PendingSignal(Class<?> type, @Nullable Object payload) {}

    private WorkflowRepro(WorkflowHandler<I, O> handler, PayloadCodecs codecs) {
        this.definition = WorkflowDefinition.of(Objects.requireNonNull(handler, "handler"), _ -> {}, Map.of());
        this.codecs = Objects.requireNonNull(codecs, "codecs");
    }

    /** Creates a local workflow replayer using the given {@link PayloadCodecs}. */
    public static <I, O> WorkflowRepro<I, O> of(WorkflowHandler<I, O> handler, PayloadCodecs codecs) {
        return new WorkflowRepro<>(handler, codecs);
    }

    /** Creates a local workflow replayer using {@link PayloadCodecs#builtIn()}. */
    public static <I, O> WorkflowRepro<I, O> of(WorkflowHandler<I, O> handler) {
        return new WorkflowRepro<>(handler, PayloadCodecs.builtIn());
    }

    /** Rewinds to the failing or stuck step (the default). */
    public WorkflowRepro<I, O> fromFailure() {
        this.mode = Mode.FROM_FAILURE;
        this.fromStepPath = null;
        return this;
    }

    /** Rewinds to just before {@code stepPath}, re-executing {@code stepPath} and later steps. */
    public WorkflowRepro<I, O> fromStep(String stepPath) {
        this.mode = Mode.FROM_STEP;
        this.fromStepPath = Checks.notBlank(stepPath, "stepPath");
        return this;
    }

    /** Keeps all recorded entries in the bundle and resumes from where the run stopped. */
    public WorkflowRepro<I, O> resume() {
        this.mode = Mode.RESUME;
        this.fromStepPath = null;
        return this;
    }

    /** Replaces the recorded value of a kept step before replay starts. */
    public WorkflowRepro<I, O> overrideStep(String stepPath, @Nullable Object value) {
        stepOverrides.put(Checks.notBlank(stepPath, "stepPath"), value);
        return this;
    }

    /** Replaces the workflow input before replay starts. */
    public WorkflowRepro<I, O> overrideInput(@Nullable I input) {
        this.inputOverridden = true;
        this.inputOverride = input;
        return this;
    }

    /** Halts replay right after {@code stepPath} records its result, without executing downstream steps. */
    public WorkflowRepro<I, O> stopAfter(String stepPath) {
        this.stopAfterStep = Checks.notBlank(stepPath, "stepPath");
        return this;
    }

    /** Includes any waiting queue messages captured in the bundle's {@code waitingMessages}. */
    public WorkflowRepro<I, O> includeWaitingMessages() {
        this.includeWaitingMessages = true;
        return this;
    }

    /** Injects a signal into the replayed run. */
    public WorkflowRepro<I, O> withSignal(Object payload) {
        return withSignal(WorkflowOperations.typeOf(payload), payload);
    }

    /** Injects a typed signal into the replayed run. */
    public <S> WorkflowRepro<I, O> withSignal(Class<S> signalType, @Nullable S payload) {
        extraSignals.add(new PendingSignal(Objects.requireNonNull(signalType, "signalType"), payload));
        return this;
    }

    /** Stubs a child workflow invoked after the rewind point. */
    @SuppressWarnings("unchecked")
    public <CI, CO> WorkflowRepro<I, O> withChild(
        Class<? extends WorkflowSpec<CI, CO>> childSpec, Function<@Nullable CI, @Nullable CO> child
    ) {
        children.put(WorkflowDescriptor.nameOf(childSpec), input -> child.apply((CI) input));
        return this;
    }

    /** Maps a renamed or moved class name from the production journal to its current class. */
    public WorkflowRepro<I, O> typeAlias(String recordedName, Class<?> type) {
        aliases.put(Checks.notBlank(recordedName, "recordedName"), Objects.requireNonNull(type, "type"));
        return this;
    }

    /** Overrides the initial replay clock (defaults to the failing step's timestamp or {@link ReproBundle#dbClock()}). */
    public WorkflowRepro<I, O> clock(Instant initialTime) {
        this.clockOverride = Objects.requireNonNull(initialTime, "initialTime");
        return this;
    }

    /** Outcome of a local {@link WorkflowRepro#replay(ReproBundle)} execution. */
    public record Result<O>(
        RunStatus status,
        @Nullable RunOutcome<O> outcome,
        @Nullable String stoppedAfterStep,
        List<String> executedSteps,
        List<TaskDraft<?>> pushedTasks,
        List<ReplayResult.Problem> preflightProblems
    ) {
        public Result {
            executedSteps = List.copyOf(executedSteps);
            pushedTasks = List.copyOf(pushedTasks);
            preflightProblems = List.copyOf(preflightProblems);
        }

        public boolean stoppedEarly() {
            return stoppedAfterStep != null;
        }
    }

    /**
     * Executes the workflow synchronously on the calling thread using the production journal from {@code bundle}.
     * Earlier steps return their journaled values without calling external dependencies; execution starts at the
     * selected rewind point so breakpoints in your IDE hit directly.
     */
    public Result<O> replay(ReproBundle bundle) {
        Objects.requireNonNull(bundle, "bundle");
        if (bundle.kind() != ReproBundle.Kind.WORKFLOW || bundle.workflow() == null) {
            throw new IllegalArgumentException(
                "Expected a WORKFLOW repro bundle, got " + bundle.kind() + " (use VardeRepro for task bundles)");
        }
        ReproBundle.WorkflowData wf = bundle.workflow();
        Checks.that(definition.name().equals(wf.workflowName()),
            "The repro bundle is of workflow '" + wf.workflowName() + "', not '" + definition.name() + "'");

        Values values = new Values(Map.copyOf(aliases), codecs);
        Stored input = inputOverridden
            ? values.encodeExactly("input", inputOverride, definition.descriptor().inputType().type())
            : toStored(wf.input());

        List<Entry> allEntries = wf.journal().stream().map(WorkflowRepro::toEntry).toList();
        Instant initialClock = resolveInitialClock(bundle, allEntries);
        List<Entry> kept = new ArrayList<>(Journal.reopened(allEntries, selectEntries(allEntries)));
        kept = applyStepOverrides(kept, values);

        RunRow run = new RunRow(wf.runId(), wf.workflowName(), wf.businessKey(), wf.parentRunId(), wf.parentWorkflow(),
            wf.workflowVersion(), wf.startsAt(), input);
        run.headers = wf.headers();
        run.revision = wf.revision();
        run.generation = wf.generation();
        run.status = RunStatus.RUNNING;
        run.replaceJournal(Journal.of(kept));

        // Pre-flight check on the kept journal prefix (non-executing) to surface any schema/code drift
        RunRow preflightRow = new RunRow(wf.runId(), wf.workflowName(), wf.businessKey(), wf.parentRunId(), wf.parentWorkflow(),
            wf.workflowVersion(), wf.startsAt(), input);
        preflightRow.headers = wf.headers();
        preflightRow.generation = wf.generation();
        preflightRow.status = RunStatus.RUNNING;
        preflightRow.replaceJournal(Journal.of(kept));
        ReplayResult preflight = new Activation<>(definition, preflightRow, new PreflightBackend(values, initialClock),
            new Batch<>(1, 1), Runnable::run).replay();

        Set<String> baselineSteps = new HashSet<>();
        for (Entry e : kept) {
            if (!e.isLoose() && e.status() != StepStatus.PENDING) {
                baselineSteps.add(e.path());
            }
        }

        // Inject extra signals into the journal before activation
        long nextSigId = 900_000L;
        for (PendingSignal sig : extraSignals) {
            Stored encoded = values.encodeExactly("signal", sig.payload(), sig.type());
            run.journal().add(new Entry(Journal.signalPath(nextSigId++), EventKind.SIGNAL, StepStatus.OK, initialClock,
                0, SpecResolver.resolveName(sig.type()), encoded, null));
        }

        Memory memory = new Memory(run, values, initialClock, baselineSteps);
        memory.messages.add(new Backend.Message(run.workflow, run.id, null));
        if (includeWaitingMessages) {
            for (ReproBundle.WaitingMessageData waiting : wf.waitingMessages()) {
                for (ReproBundle.JournalEntryData entryData : waiting.entries()) {
                    memory.messages.add(new Backend.Message(run.workflow, run.id, toEntry(entryData)));
                }
            }
        }
        memory.execute();

        @SuppressWarnings("unchecked")
        O decodedOutput = run.output == null ? null
            : (O) values.decode("output", run.output, definition.descriptor().outputType().type());
        RunOutcome<O> outcome = RunOutcome.of(run.status, decodedOutput, run.error, run.cancelReason);
        return new Result<>(run.status, outcome, memory.stoppedAt, memory.executedSteps, memory.pushed, preflight.problems());
    }

    private Instant resolveInitialClock(ReproBundle bundle, List<Entry> entries) {
        if (clockOverride != null) {
            return clockOverride;
        }
        if (mode == Mode.FROM_FAILURE) {
            for (int i = entries.size() - 1; i >= 0; i--) {
                Entry e = entries.get(i);
                if (!e.isLoose() && (e.status() == StepStatus.FAILED || Activation.UNCAUGHT.equals(e.ref()))) {
                    return e.at();
                }
            }
        } else if (mode == Mode.FROM_STEP && fromStepPath != null) {
            for (Entry e : entries) {
                if (Journal.stepOf(e).equals(fromStepPath)) {
                    return e.at();
                }
            }
        }
        return bundle.dbClock();
    }

    private List<Entry> selectEntries(List<Entry> all) {
        return switch (mode) {
            case RESUME -> new ArrayList<>(all);
            case FROM_STEP -> selectBeforeStep(all, Objects.requireNonNull(fromStepPath));
            case FROM_FAILURE -> selectBeforeFailure(all);
        };
    }

    private static List<Entry> selectBeforeStep(List<Entry> all, String stepPath) {
        Set<String> keptPaths = new HashSet<>();
        for (Entry entry : all) {
            String step = Journal.stepOf(entry);
            if (step.equals(stepPath) || step.startsWith(stepPath + "/") || step.startsWith(stepPath + "[")) {
                List<Entry> kept = new ArrayList<>();
                for (Entry e : all) {
                    if (e.kind() == EventKind.COMPENSATION) {
                        continue;
                    }
                    if (e.isLoose() || keptPaths.contains(e.path())) {
                        kept.add(e);
                    }
                }
                return kept;
            }
            keptPaths.add(entry.path());
        }
        throw new IllegalArgumentException("Step '" + stepPath + "' not found in bundle journal");
    }

    private static List<Entry> selectBeforeFailure(List<Entry> all) {
        Set<String> undone = new HashSet<>();
        for (Entry e : all) {
            if (e.kind() == EventKind.COMPENSATION) {
                undone.add(e.path().substring("/comp/".length()));
            }
        }
        List<Entry> kept = new ArrayList<>();
        Set<String> ended = new HashSet<>();
        List<String> gone = new ArrayList<>();
        for (Entry entry : all) {
            if (entry.kind() == EventKind.COMPENSATION) {
                continue;
            }
            String path = entry.path();
            String in = path.substring(0, path.lastIndexOf('/') + 1);
            boolean failed = !entry.isLoose() && (entry.status() == StepStatus.FAILED
                || Activation.UNCAUGHT.equals(entry.ref())
                || ended.contains(in)
                || gone.stream().anyMatch(path::startsWith));
            if (failed) {
                ended.add(in);
                gone.add(path + "/");
            } else if (!undone.contains(Journal.stepOf(entry))) {
                kept.add(entry);
            } else if (entry.source() != null) {
                kept.add(entry.with(StepStatus.PENDING, null, null));
            }
        }
        return kept;
    }

    private List<Entry> applyStepOverrides(List<Entry> kept, Values values) {
        if (stepOverrides.isEmpty()) {
            return kept;
        }
        List<Entry> out = new ArrayList<>(kept);
        for (Map.Entry<String, @Nullable Object> override : stepOverrides.entrySet()) {
            String stepPath = override.getKey();
            Object newValue = override.getValue();
            boolean replaced = false;
            for (int i = 0; i < out.size(); i++) {
                Entry e = out.get(i);
                if (!e.isLoose() && e.path().equals(stepPath)) {
                    Stored existing = e.value();
                    Type declared = existing != null && existing.type() != null
                        ? Object.class
                        : (newValue != null ? newValue.getClass() : Object.class);
                    Stored encoded = values.encode("override of step '" + stepPath + "'", newValue, declared);
                    out.set(i, new Entry(e.path(), e.kind(), StepStatus.OK, e.at(), e.durationMs(), e.name(), encoded, e.ref()));
                    replaced = true;
                    break;
                }
            }
            if (!replaced) {
                throw new IllegalArgumentException(
                    "Cannot override step '" + stepPath + "': it is not in the kept journal prefix");
            }
        }
        return out;
    }

    static Stored toStored(ReproBundle.StoredValue v) {
        if (v.redacted()) {
            throw new IllegalStateException(
                "A required workflow value was redacted during export (binary payload); cannot replay without it");
        }
        byte[] bytes = v.toBytes();
        return new Stored(v.type(), v.contentType(), bytes == null ? new byte[0] : bytes);
    }

    static Entry toEntry(ReproBundle.JournalEntryData d) {
        return new Entry(
            d.path(),
            EventKind.valueOf(d.kind()),
            StepStatus.valueOf(d.status()),
            d.at(),
            d.durationMs(),
            d.name(),
            d.value() == null ? null : toStored(d.value()),
            d.ref()
        );
    }

    private static final class StopAfterSignal extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private static final class PreflightBackend implements Backend {
        private final Values values;
        private final Instant clock;

        PreflightBackend(Values values, Instant clock) {
            this.values = values;
            this.clock = clock;
        }

        @Override public Instant now() { return clock; }
        @Override public Values values() { return values; }
        @Override public WorkflowObserver observer() { return WorkflowObserver.NOOP; }
        @Override public WorkflowOptions options(String workflow) { return WorkflowOptions.defaults(); }
        @Override public void save(Save save) { throw new UnsupportedOperationException(); }
        @Override public <R extends @Nullable Object> R transact(SqlCode<R> code) { throw new UnsupportedOperationException(); }
        @Override public @Nullable UUID holder(String workflow, String key) { return null; }
        @Override public @Nullable Entry result(UUID run) { return null; }
        @Override public List<Message> cancelChildren(RunRow run) { return List.of(); }
    }

    private final class Memory implements Backend {
        private final RunRow run;
        private final Values values;
        private final Set<String> baselineSteps;
        private final List<Message> messages = new ArrayList<>();
        private final List<TaskDraft<?>> pushed = new ArrayList<>();
        private final List<String> executedSteps = new ArrayList<>();
        private Instant clock;
        private @Nullable String stoppedAt;
        private @Nullable UnsupportedOperationException unsupported;

        Memory(RunRow run, Values values, Instant initialClock, Set<String> baselineSteps) {
            this.run = run;
            this.values = values;
            this.clock = initialClock;
            this.baselineSteps = new HashSet<>(baselineSteps);
        }

        void execute() {
            for (int i = 0; i < MOST; i++) {
                if (stoppedAt != null || !run.status.isOpen()) {
                    return;
                }
                Message next = pollNext();
                if (next == null) {
                    return;
                }
                // Run synchronously on the calling thread so IDE breakpoints step directly into workflow code.
                Batch<I> batch = new Batch<>(1, definition.options().stepConcurrency());
                Decision decision = new Activation<>(definition, run, this, batch, Runnable::run)
                    .run(0, () -> next.entry() == null ? List.of() : List.of(next.entry()));
                if (unsupported != null) {
                    throw unsupported;
                }
                if (stoppedAt != null) {
                    return;
                }
                if (decision instanceof Decision.Retry(_, var delay, _)) {
                    messages.add(new Message(run.workflow, run.id, delay == null ? clock : clock.plus(delay), next.entry(), null));
                }
            }
            throw new IllegalStateException("The replayed workflow did not settle after " + MOST + " activations");
        }

        private @Nullable Message pollNext() {
            if (messages.isEmpty()) {
                return null;
            }
            messages.stream().map(m -> Objects.requireNonNullElse(m.at(), clock)).min(Comparator.naturalOrder())
                .filter(clock::isBefore).ifPresent(t -> clock = t);
            for (int i = 0; i < messages.size(); i++) {
                Message m = messages.get(i);
                if (m.at() == null || !m.at().isAfter(clock)) {
                    messages.remove(i);
                    return m;
                }
            }
            return null;
        }

        @Override
        public void save(Save save) {
            for (Entry e : save.run().journal().entries()) {
                if (!e.isLoose() && e.status() != StepStatus.PENDING && baselineSteps.add(e.path())) {
                    executedSteps.add(e.path());
                }
            }
            messages.addAll(save.messages().stream().filter(m -> m.run().equals(run.id)).toList());
            pushed.addAll(save.pushes());
            save.children().forEach(child -> messages.add(new Message(run.workflow, run.id, callChild(child))));
            if (stopAfterStep != null && executedSteps.contains(stopAfterStep)) {
                stoppedAt = stopAfterStep;
                throw new StopAfterSignal();
            }
        }

        private Entry callChild(NewRun child) {
            Function<@Nullable Object, @Nullable Object> stub = children.get(child.workflow());
            Checks.that(stub != null, "Stub child workflow '" + child.workflow() + "' with withChild(...)");
            RunOutcome<Stored> outcome;
            try {
                Object decodedInput = values.decode("child input", child.input(), Object.class);
                Object result = Objects.requireNonNull(stub).apply(decodedInput);
                outcome = new RunOutcome.Completed<>(values.encode("child result", result, Object.class));
            } catch (RuntimeException e) {
                outcome = new RunOutcome.Failed<>(WorkflowError.of(e));
            }
            return Activation.result(child.id(), outcome, clock);
        }

        @Override public Instant now() { return clock; }
        @Override public Values values() { return values; }
        @Override public WorkflowObserver observer() { return WorkflowObserver.NOOP; }

        @Override
        public WorkflowOptions options(String workflow) {
            if (!workflow.equals(definition.name())) {
                Checks.that(children.containsKey(workflow), "Stub child workflow '" + workflow + "' with withChild(...)");
            }
            return WorkflowOptions.defaults();
        }

        @Override public boolean retries() { return false; }

        @Override
        public <R extends @Nullable Object> R transact(SqlCode<R> code) {
            unsupported = new UnsupportedOperationException(
                "transact steps need a database; test this workflow with WorkflowTester");
            throw unsupported;
        }

        @Override public @Nullable UUID holder(String workflow, String key) { return null; }
        @Override public @Nullable Entry result(UUID runId) { return null; }
        @Override public List<Message> cancelChildren(RunRow run) { return List.of(); }
    }
}
