package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.RetryPolicy.FailureKind;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Journal.Chunk;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Node.Await;
import io.github.khopland.varde.workflow.Node.AwaitChild;
import io.github.khopland.varde.workflow.Node.Call;
import io.github.khopland.varde.workflow.Node.Child;
import io.github.khopland.varde.workflow.Node.Expected;
import io.github.khopland.varde.workflow.Node.Fork;
import io.github.khopland.varde.workflow.Node.Items;
import io.github.khopland.varde.workflow.Node.Patch;
import io.github.khopland.varde.workflow.Node.When;
import io.github.khopland.varde.workflow.Values.Stored;
import io.github.khopland.varde.workflow.Workflow.Run;
import io.github.khopland.varde.workflow.WorkflowObserver.ActivationOutcome;
import io.github.khopland.varde.workflow.WorkflowObserver.StepOutcome;
import java.lang.ScopedValue.CallableOp;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes a run from a message that it got to where it must wait again, fails or finishes. It goes through the steps
 * from the first one: a step that the journal has only gives its values back.
 */
final class Activation<I, O> {

    private static final Logger log = LoggerFactory.getLogger(Activation.class);
    private static final Duration CHILD_POLL = Duration.ofSeconds(30);
    /** Marks a child that has another parent, so that nobody tells this run when it finishes. */
    static final String FOREIGN = "foreign";
    /** Marks the failure of a step that made the method of a {@link Flow} fail, rather than one that it caught. */
    static final String UNCAUGHT = "uncaught";
    private static final String REFUSAL =
        "in workflow code: write on the connection of a transact(...) / transactBatch(...) step, which commits exactly once";

    /** How the activation ends. */
    sealed interface End {}

    private enum Quiet implements End {
        /** The run waits for something. */
        WAITING,
        /** The run cannot execute now. It only keeps the message. */
        RESTING
    }

    private record Decided(WorkflowDecision decision) implements End {}

    private record Retry(Throwable cause, Duration delay, int failures) implements End {}

    private record Stuck(Throwable cause) implements End {}

    /** Nothing more can be saved, so the message must be handled again. */
    private record Lost(Throwable cause, boolean fenced) implements End {}

    /** Leaves the steps. An error, so that a method that catches exceptions around its steps lets it through. */
    @SuppressWarnings("serial")
    static final class Halt extends Error {
        private final End end;

        Halt(End end) {
            super(null, null, false, false);
            this.end = end;
        }
    }

    /** The user's part of a transaction went well, but not the rest. */
    @SuppressWarnings("serial")
    private static final class NotSaved extends RuntimeException {
        NotSaved(VardeException cause) {
            super(cause);
        }
    }

    private record Undoable<I>(Node.Undo<I> undo, String path, Scope scope) {}

    final RunRow row;
    private final WorkflowDefinition<I, O> definition;
    private final Backend backend;
    private final Batch<I> batch;
    private final Consumer<Runnable> threadContext;
    private final Scope root;
    /** Complete unless a branch of the run writes the row. */
    private final AtomicReference<CompletableFuture<Boolean>> saving =
        new AtomicReference<>(CompletableFuture.completedFuture(true));
    private List<NewRun> children = new ArrayList<>();
    private List<Message> messages = new ArrayList<>();
    private List<TaskDraft<?>> pushes = new ArrayList<>();
    private List<RunRow.Waiting> received = new ArrayList<>();
    /** Whether the row must be written though the journal has nothing new. */
    private boolean touched;
    /** How many times the run was to be saved, and the last of them that succeeded. */
    private volatile int begun;
    private volatile int written;
    private RunStatus savedStatus;
    private volatile boolean progressed;
    private volatile @Nullable End end;
    private Instant earliest = Instant.MIN;
    private @Nullable Object input;
    private boolean inputRead;
    /** What can be undone, by the path of its entry. Null unless the activation only looks for that. */
    private @Nullable Map<String, Undoable<I>> undoables;
    private ActivationOutcome outcome = ActivationOutcome.SKIPPED;
    /** What a replay finds. Null unless the activation only goes through what the journal has, to check the code. */
    private @Nullable Replayed replay;

    /** For a {@link Flow}: what the journal had when the activation began, by what comes before the names of the steps. */
    private Map<String, List<Entry>> recorded = Map.of();

    /** What a replay has found so far. */
    private static final class Replayed {
        final List<String> resumesAt = new ArrayList<>();
        final Map<String, Boolean> patches = new LinkedHashMap<>();
        final List<ReplayResult.Problem> problems = new ArrayList<>();
        final Set<String> awaitedSignals = new java.util.LinkedHashSet<>();

        void read(String path, Supplier<@Nullable Object> value) {
            try {
                Object _ = value.get();
            } catch (RuntimeException e) {
                problems.add(new ReplayResult.Problem(ReplayResult.Kind.UNREADABLE, path, String.valueOf(e.getMessage())));
            }
        }
    }

    /** {@code threadContext} runs code with the logging and tracing context of the activation. */
    Activation(WorkflowDefinition<I, O> definition, RunRow row, Backend backend, Batch<I> batch, Consumer<Runnable> threadContext) {
        this.definition = definition;
        this.row = row;
        this.backend = backend;
        this.batch = batch;
        this.threadContext = threadContext;
        this.root = new Scope(batch.scope);
        this.savedStatus = row.status;
    }

    /** Handles a message and says what becomes of it. */
    Decision run(long messageId, Supplier<List<Entry>> message) {
        long started = System.nanoTime();
        long activation = row.revision;
        try (WorkflowObserver.Scope _ = backend.observer().openActivationScope(row.workflow, row.id, activation)) {
            return conclude(advance(messageId, message));
        } finally {
            backend.observer().onActivationCompleted(row.workflow, row.id, activation, outcome, System.nanoTime() - started);
        }
    }

    Instant now() {
        Instant now = backend.now();
        return now.isBefore(earliest) ? earliest : now;
    }

    @SuppressWarnings({"unchecked", "NullAway"}) // the input is null if the run was started with null
    synchronized I input() {
        if (!inputRead) {
            input = backend.values().decode("input of run " + row.id, row.input, definition.descriptor().inputType().type());
            inputRead = true;
        }
        return (I) input;
    }

    /** Says which step of which run this is, the same each time. */
    String pathInRun(String path) {
        return row.id + (row.generation == 0 ? "/" : "/g" + row.generation + "/") + path;
    }

    // ---- from the message to the end ----

    private End advance(long messageId, Supplier<List<Entry>> message) {
        try {
            if (row.status.isTerminal()) {
                return Quiet.RESTING;
            }
            message.get().forEach(entry -> receive(messageId, entry));
            for (RunRow.Waiting other : row.waiting) {
                // This message waits too if the node has lost its lease. It must stay: it is what wakes the run after a failure
                if (other.task() != messageId) {
                    Journal.decode(other.payload()).forEach(entry -> receive(other.task(), entry));
                    received.add(other);
                }
            }
            boolean early = row.startsAt != null && now().isBefore(row.startsAt);
            if (row.status == RunStatus.COMPENSATION_FAILED
                || (!row.cancelRequested && (early || row.status == RunStatus.STUCK))) {
                return Quiet.RESTING;
            }
            if (row.status == RunStatus.COMPENSATING) {
                return new Decided(new WorkflowDecision.Fail(Objects.requireNonNullElse(row.error, WorkflowError.UNKNOWN)));
            }
            if (row.cancelRequested) {
                backend.cancelChildren(row).forEach(messages::add);
                return new Decided(new WorkflowDecision.Fail(WorkflowError.UNKNOWN));
            }
            row.status = RunStatus.RUNNING;
            if (definition.workflow().method() != null) {
                return end(follow(root));
            }
            if (!walk(definition.workflow().nodes(), "", root, () -> false)) {
                return Quiet.WAITING;
            }
            Visit<I> last = new Visit<>(this, "__return", root, true);
            return new Decided(WorkflowDecision.complete(evaluate(last, () -> definition.workflow().output().run(last, batch.context))));
        } catch (Halt halt) {
            End first = end;
            return first != null ? first : halt.end;
        } catch (CheckpointException e) {
            return new Stuck(e);
        } finally {
            batch.leave();
        }
    }

    /**
     * Goes through what the journal has with this code, and executes nothing. It ends where the run would go on, and says
     * what in the journal this code cannot read or does not have.
     */
    ReplayResult replay() {
        Replayed replayed = new Replayed();
        replay = replayed;
        try {
            replayed.read("input", this::input);
            if (definition.workflow().method() != null) {
                if (replayed.problems.isEmpty()) {
                    Strand.Outcome<@Nullable O> outcome = follow(root);
                    if (outcome instanceof Strand.Thrown<@Nullable O> thrown && thrown.cause() instanceof Error error) {
                        throw error;
                    }
                }
            } else {
                boolean _ = walk(definition.workflow().nodes(), "", root, () -> false);
            }
        } catch (CheckpointException e) {
            replayed.problems.add(new ReplayResult.Problem(ReplayResult.Kind.UNREADABLE, "", String.valueOf(e.getMessage())));
        } finally {
            replay = null;
        }
        Workflow<I, O> workflow = definition.workflow();
        for (Entry entry : row.journal().entries()) {
            String path = entry.path();
            if (workflow.method() == null && !path.startsWith("/") && entry.kind() != EventKind.BRANCH && !workflow.hasPath(Journal.stepOf(entry))) {
                replayed.problems.add(new ReplayResult.Problem(ReplayResult.Kind.UNKNOWN_STEP, Journal.stepOf(entry),
                    "The run has done step '" + Journal.stepOf(entry) + "', which this code does not have"));
            }
        }
        return new ReplayResult(row.id, row.workflow, row.key, row.status, List.copyOf(replayed.resumesAt),
            Collections.unmodifiableMap(replayed.patches), replayed.problems.stream().distinct().toList());
    }

    Set<String> awaitedSignals() {
        Replayed replayed = new Replayed();
        replay = replayed;
        try {
            replayed.read("input", this::input);
            if (definition.workflow().method() != null) {
                if (replayed.problems.isEmpty()) {
                    Strand.Outcome<@Nullable O> outcome = follow(root);
                    if (outcome instanceof Strand.Thrown<@Nullable O> thrown && thrown.cause() instanceof Error error) {
                        throw error;
                    }
                }
            } else {
                boolean _ = walk(definition.workflow().nodes(), "", root, () -> false);
            }
        } catch (CheckpointException _) {
            // Best-effort inspection; return whatever signals were reached.
        } finally {
            replay = null;
        }
        return Set.copyOf(replayed.awaitedSignals);
    }

    private void receive(long messageId, Entry entry) {
        if (entry.path().equals(Journal.CANCEL)) {
            if (row.status != RunStatus.COMPENSATING && !row.cancelRequested) {
                row.cancelRequested = true;
                row.cancelReason = entry.value() == null ? null : entry.text();
                touched = true;
            }
        } else if (entry.kind() == EventKind.TIMER) {
            earliest = entry.at().isAfter(earliest) ? entry.at() : earliest;
        } else {
            boolean signal = entry.kind() == EventKind.SIGNAL;
            Entry received = signal ? entry.at(Journal.signalPath(messageId)) : entry;
            if (row.journal().get(received.path()) == null
                && !(signal && row.journal().hasReceived(String.valueOf(entry.name()), entry.ref()))) {
                row.journal().add(received);
            }
        }
    }

    private Decision conclude(End how) {
        try {
            return switch (how) {
                case Quiet.RESTING -> {
                    save();
                    yield Decision.success();
                }
                case Quiet.WAITING -> {
                    row.status = RunStatus.WAITING;
                    save();
                    outcome = ActivationOutcome.PARKED;
                    yield Decision.success();
                }
                case Lost(Throwable cause, boolean fenced) -> {
                    outcome = fenced ? ActivationOutcome.FENCE_LOST : ActivationOutcome.RETRIED;
                    yield fenced ? Decision.retryUncounted(Duration.ZERO, cause) : Decision.retry(cause);
                }
                case Retry(Throwable cause, Duration delay, int failures) -> {
                    if (row.status != RunStatus.COMPENSATING) {
                        row.error = WorkflowError.of(cause);
                    }
                    row.failures = failures;
                    touched = true;
                    save();
                    outcome = ActivationOutcome.RETRIED;
                    yield Decision.retryAfter(delay, cause);
                }
                case Stuck(Throwable cause) -> {
                    log.warn("Run {} of workflow '{}' is stuck", row.id, row.workflow, cause);
                    row.error = WorkflowError.of(cause);
                    yield giveUp(RunStatus.STUCK, ActivationOutcome.STUCK, cause);
                }
                case Decided(WorkflowDecision decision) -> switch (decision) {
                    case WorkflowDecision.Complete(Object output) -> finish(RunStatus.COMPLETED, backend.values().encodeExactly(
                        "output of workflow '" + row.workflow + "'", output, definition.descriptor().outputType().type()));
                    case WorkflowDecision.Fail(WorkflowError error) -> fail(error);
                    case WorkflowDecision.ContinueAsNew(Object next) -> startOver(next);
                    case WorkflowDecision.RetryAfter(Duration delay, String reason) -> conclude(new Retry(
                        new VardeException(reason != null ? reason : "A step asked to be retried"), delay, row.failures));
                    case WorkflowDecision.Continue _ -> throw new IllegalStateException("The run has no reason to end");
                };
            };
        } catch (Halt halt) {
            return conclude(halt.end);
        } catch (CheckpointException e) {
            return conclude(new Stuck(e));
        }
    }

    private Decision giveUp(RunStatus status, ActivationOutcome what, Throwable cause) {
        row.status = status;
        save();
        outcome = what;
        return Decision.deadLetter(cause);
    }

    private Decision finish(RunStatus status, @Nullable Stored output) {
        row.status = status;
        row.output = output;
        row.failures = 0;
        if (status != RunStatus.FAILED) {
            row.error = null;
        }
        if (row.parent != null && row.parentWorkflow != null) {
            messages.add(new Message(row.parentWorkflow, row.parent, result(row.id, Objects.requireNonNull(
                RunOutcome.of(status, output, row.error, row.cancelReason)), now())));
        }
        save(now().plus(definition.options().retention()), null);
        backend.finished(row);
        outcome = switch (status) {
            case COMPLETED -> ActivationOutcome.COMPLETED;
            case CANCELLED -> ActivationOutcome.CANCELLED;
            default -> ActivationOutcome.FAILED;
        };
        return Decision.success();
    }

    /** What the parent of a finished run gets. */
    static Entry result(UUID run, RunOutcome<Stored> outcome, Instant at) {
        String path = Journal.childPath(Journal.shortId(run));
        return outcome instanceof RunOutcome.Completed<Stored>(Stored output)
            ? new Entry(path, EventKind.CHILD_DONE, StepStatus.OK, at, output)
            : new Entry(path, EventKind.CHILD_DONE, StepStatus.FAILED, at,
                Stored.text(String.valueOf(new WorkflowFailedException(run, outcome).getMessage())));
    }

    private Decision startOver(@Nullable Object next) {
        Stored nextInput = backend.values().encodeExactly("input of run " + row.id, next, definition.descriptor().inputType().type());
        Journal journal = row.journal();
        List<Entry> kept = new ArrayList<>(journal.entries(Entry::isState));
        List<Entry> open = journal.openSignals();
        for (Entry signal : journal.entries(Entry::isSignal)) {
            if (open.contains(signal)) {
                kept.add(signal);
            } else if (signal.ref() != null) { // so that another signal with the same key is still a duplicate
                kept.add(signal.with(StepStatus.SKIPPED, null, signal.ref()));
            }
        }
        row.replaceJournal(Journal.of(kept));
        row.generation++;
        row.status = RunStatus.RUNNING;
        row.failures = 0;
        row.error = null;
        messages.add(new Message(row.workflow, row.id, null));
        save(null, nextInput);
        outcome = ActivationOutcome.CONTINUED_AS_NEW;
        return Decision.success();
    }

    // ---- a plain method ----

    /** Runs the method of the workflow, from what the journal has to where it ends or must wait. */
    private Strand.Outcome<@Nullable O> follow(Scope scope) {
        Workflow.Method<I, O> method = Objects.requireNonNull(definition.workflow().method());
        I input = input();
        Map<String, List<Entry>> all = new HashMap<>();
        for (Entry entry : row.journal().entries()) {
            if (!entry.path().startsWith("/")) {
                all.computeIfAbsent(entry.path().substring(0, entry.path().lastIndexOf('/') + 1), _ -> new ArrayList<>()).add(entry);
            }
        }
        recorded = all;
        Instant created = Instant.ofEpochMilli(row.id.getMostSignificantBits() >>> 16);
        return new Strand<>(this, "", scope, created).<@Nullable O>follow(flow -> method.run(input, flow));
    }

    private End end(Strand.Outcome<@Nullable O> outcome) {
        End first = end;
        if (first != null) {
            return first;
        }
        return switch (outcome) {
            case Strand.Halted<@Nullable O> halted -> halted.halt().end;
            case Strand.Done<@Nullable O> done -> new Decided(WorkflowDecision.complete(done.value()));
            case Strand.Thrown<@Nullable O> thrown -> {
                Throwable t = thrown.cause();
                if (t instanceof Error) {
                    yield broken(t).end;
                }
                for (StepFailedException step : failedSteps(t)) {
                    Entry entry = row.journal().get(step.entry());
                    if (entry != null) {
                        stage(entry.with(entry.status(), entry.value(), UNCAUGHT));
                    }
                }
                yield new Decided(new WorkflowDecision.Fail(t instanceof StepFailedException e ? e.error() : WorkflowError.of(t)));
            }
        };
    }

    /** The code or the node is broken, rather than that the method wants the run to fail. So nothing is undone. */
    private Halt broken(Throwable error) {
        Halt again = again(new Visit<>(this, "__method", root, true), null, error);
        return again != null ? again : halt(root, new Stuck(error));
    }

    /** The failures of steps that made the method fail: several, if branches failed at the same time. */
    private static List<StepFailedException> failedSteps(Throwable error) {
        Throwable t = error;
        for (int i = 0; t != null && i < 100; i++) {
            List<StepFailedException> steps = Stream.concat(Stream.of(t), Stream.of(t.getSuppressed()))
                .filter(StepFailedException.class::isInstance).map(StepFailedException.class::cast).toList();
            if (!steps.isEmpty()) {
                return steps;
            }
            t = t.getCause();
        }
        return List.of();
    }

    List<Entry> recordedIn(String prefix) {
        return recorded.getOrDefault(prefix, List.of());
    }

    /** Runs code of the method. While it makes a call of the flow, it is not in {@code scope}. */
    <R extends @Nullable Object> R method(Scope scope, CallableOp<R, Exception> code) throws Exception {
        return scope.running(() -> TopicScope.callWithoutStaging(REFUSAL, code));
    }

    /** Runs a branch of the method, on a thread of its own unless it executes nothing. */
    void beside(Runnable branch, Consumer<Throwable> broken) {
        if (looking()) {
            branch.run();
            return;
        }
        Thread.ofVirtual().name("varde-workflow-" + row.workflow).start(() -> {
            try {
                threadContext.accept(branch);
            } catch (Throwable t) {
                broken.accept(t);
            }
        });
    }

    /** Ends the activation because Varde itself failed, so that the message is handled again. */
    Halt lost(Scope scope, Throwable cause) {
        return halt(scope, new Lost(cause, false));
    }

    /** What leaves the method if the activation has ended, or else null. */
    @Nullable Halt ended(Scope scope) {
        return end != null || scope.isStopped() ? stopped() : null;
    }

    /** What leaves a method that has got to a step which the run can't do yet. */
    Halt waiting(String path) {
        Replayed replayed = replay;
        if (replayed != null) {
            replayed.resumesAt.add(path);
        }
        return new Halt(Quiet.WAITING);
    }

    Halt stuck(Scope scope, CheckpointException cause) {
        Replayed replayed = replay;
        if (replayed == null) {
            return halt(scope, new Stuck(cause));
        }
        replayed.problems.add(cause instanceof CodeChangedException changed
            ? new ReplayResult.Problem(ReplayResult.Kind.CODE_CHANGED, changed.step(), String.valueOf(changed.getMessage()))
            : new ReplayResult.Problem(ReplayResult.Kind.UNREADABLE, "", String.valueOf(cause.getMessage())));
        return new Halt(Quiet.WAITING);
    }

    Halt decided(Scope scope, WorkflowDecision decision) {
        return halt(scope, new Decided(decision));
    }

    boolean patched(String path, boolean isNew) {
        Replayed replayed = replay;
        if (replayed != null) {
            replayed.patches.put(path, isNew);
        }
        return isNew;
    }

    void expect(String signal, Class<?> type) {
        definition.workflow().expect(signal, type);
    }

    /** When the child that a step started has ended. */
    Instant childEnd(String path) {
        Entry start = Objects.requireNonNull(row.journal().get(path));
        return Objects.requireNonNull(row.journal().get(Journal.childPath(start.text()))).at();
    }

    // ---- undoing ----

    /** Undoes what the run has done, the last step first, and ends it. */
    private Decision fail(WorkflowError error) {
        if (row.status != RunStatus.COMPENSATING) {
            row.error = row.cancelRequested ? null : error;
            progressed = true; // so that the failures of the undo steps are counted on their own
        }
        end = null;
        for (Undoable<I> undoable : undoables()) {
            row.status = RunStatus.COMPENSATING;
            save();
            Visit<I> visit = new Visit<>(this, "comp/" + undoable.path(), undoable.scope(), false);
            long started = System.nanoTime();
            try {
                backend.reached("before undoing step '%s'", undoable.path());
                user(visit, true, null, () -> {
                    undoable.undo().action().run(visit, batch.context);
                    return null;
                });
                backend.reached("after undoing step '%s', before that was saved", undoable.path());
            } catch (Throwable t) {
                Halt halt = failed(visit, null, t);
                if (halt != null && halt.end instanceof Decided) {
                    String name = undoable.undo().name();
                    row.error = new WorkflowError(t.getClass().getName(), "Compensation '" + name + "' failed: " + t.getMessage()
                        + (row.error == null ? "" : ". The run had failed with " + row.error), WorkflowError.of(t).stackTrace());
                    return giveUp(RunStatus.COMPENSATION_FAILED, ActivationOutcome.COMPENSATION_FAILED, t);
                }
                if (halt != null) {
                    throw halt;
                }
                throw new IllegalStateException(t);
            }
            stage(new Entry("/" + visit.path, EventKind.COMPENSATION, StepStatus.OK, now(), millisSince(started),
                undoable.undo().name(), null, null));
            progressed = true;
        }
        return finish(row.cancelRequested ? RunStatus.CANCELLED : RunStatus.FAILED, null);
    }

    /** Goes through the steps that the run has done, to find the ones that can be undone and the values they had. */
    private List<Undoable<I>> undoables() {
        Map<String, Undoable<I>> found = new HashMap<>();
        undoables = found;
        Scope scope = new Scope(batch.scope);
        if (definition.workflow().method() != null) {
            Strand.Outcome<@Nullable O> outcome = follow(scope);
            if (end != null) {
                throw stopped();
            }
            if (outcome instanceof Strand.Thrown<@Nullable O> thrown && thrown.cause() instanceof Error error) {
                throw broken(error); // or it might leave out what comes later
            }
        } else {
            walk(definition.workflow().nodes(), "", scope, () -> false);
        }
        return row.journal().entries().reversed().stream().map(entry -> found.get(entry.path())).filter(Objects::nonNull)
            .filter(undoable -> row.journal().get("/comp/" + undoable.path()) == null).toList();
    }

    void undoable(Node.Undo<I> undo, String path, Scope scope) {
        if (undoables != null) {
            undoables.put(path, new Undoable<>(undo, path, scope));
        }
    }

    private void undoable(Node<I> node, String entry, String path, Scope scope) {
        if (undoables != null && node.undo != null) {
            undoables.put(entry, new Undoable<>(node.undo, path, scope));
        }
    }

    // ---- saving ----

    synchronized void stage(Entry entry) {
        row.journal().add(entry);
    }

    private synchronized void stage(Collection<Entry> entries, List<TaskDraft<?>> drafts) {
        entries.forEach(row.journal()::add);
        pushes.addAll(drafts);
    }

    /** Wakes the run at a time, which the journal has as the end of something pending. */
    private synchronized void wakeAt(String path, EventKind kind, Instant time, @Nullable String source) {
        row.journal().add(new Entry(path, kind, StepStatus.PENDING, now(), 0, source,
            Stored.text(String.valueOf(time.toEpochMilli())), null));
        messages.add(Message.at(time, row.workflow, row.id));
    }

    void publish(Class<?> type, @Nullable Object value, boolean pure) {
        String name = SpecResolver.resolveName(type);
        stage(new Entry(Journal.statePath(name), EventKind.STATE, value == null ? StepStatus.SKIPPED : StepStatus.OK, now(),
            value == null ? null : backend.values().encodeExactly("state '" + name + "'", value, type)));
        if (!pure) {
            save();
        }
    }

    private void save() {
        save(null, null);
    }

    /**
     * Waits until no other branch writes the row. Unless this one {@code must}, it gets false as soon as another one has
     * written all that this one has done: branches that come together then write once.
     */
    private boolean lock(boolean must) {
        for (int earlier = begun;;) {
            CompletableFuture<Boolean> last = saving.get();
            last.join();
            if (!must && written > earlier) {
                return false;
            }
            if (saving.compareAndSet(last, new CompletableFuture<>())) {
                return true;
            }
        }
    }

    private void unlock() {
        saving.get().complete(true);
    }

    /** Writes what the run has done since the last time, if that is anything. */
    private void save(@Nullable Instant expiresAt, @Nullable Stored newInput) {
        if (!lock(expiresAt != null || newInput != null)) {
            return;
        }
        try {
            Save save = take(expiresAt, newInput, false);
            if (touched || row.status != savedStatus || save.chunk().unsaved() > 0 || !save.messages().isEmpty()
                || !save.received().isEmpty()) {
                write(save);
            }
        } finally {
            unlock();
        }
    }

    private void write(Save first) {
        Save save = first;
        try {
            while (!wrote(save)) {
                save = adopt(save);
            }
        } catch (RuntimeException e) {
            giveBack(save); // another branch may still save the entries that belong to this
            Lost lost = lost(e);
            end = lost;
            throw new Halt(lost);
        }
        saved(save);
    }

    /** Returns false if another run has the key of a child. */
    private boolean wrote(Save save) {
        try {
            backend.save(save);
            return true;
        } catch (VardeException e) {
            if (RunStore.KEY_TAKEN.equals(RunStore.sqlState(e))) {
                return false;
            }
            throw e;
        }
    }

    private static Lost lost(Throwable error) {
        return new Lost(error, RunStore.FENCE_LOST.equals(RunStore.sqlState(error)));
    }

    /** @param recorded a step of the run is recorded with this, so it has progressed if this is written */
    private synchronized Save take(@Nullable Instant expiresAt, @Nullable Stored newInput, boolean recorded) {
        begun++;
        if ((progressed || recorded) && end == null) {
            row.failures = 0;
        }
        Chunk chunk;
        try {
            chunk = row.journal().unsaved();
        } catch (CheckpointException e) {
            chunk = Chunk.EMPTY; // nobody can read this journal, so leave it as it is
        }
        Save save = new Save(row, chunk, now(), expiresAt, newInput, children, messages, pushes, received);
        children = new ArrayList<>();
        messages = new ArrayList<>();
        pushes = new ArrayList<>();
        received = new ArrayList<>();
        return save;
    }

    private synchronized void saved(Save save) {
        written = begun;
        row.revision++;
        row.journal().saved(save.chunk());
        savedStatus = row.status;
        touched = false;
    }

    private synchronized void giveBack(Save save) {
        children.addAll(save.children());
        messages.addAll(save.messages());
        pushes.addAll(save.pushes());
        received.addAll(save.received());
    }

    /** Takes over the runs that already have the keys of the children to start. */
    private synchronized Save adopt(Save save) {
        List<NewRun> free = new ArrayList<>();
        List<Message> others = new ArrayList<>(save.messages());
        for (NewRun child : save.children()) {
            UUID holder = holder(child, free);
            if (holder == null) {
                free.add(child);
                continue;
            }
            String id = Journal.shortId(child.id());
            row.journal().entries(e -> e.kind() == EventKind.CHILD_START && e.text().equals(id)).forEach(start ->
                row.journal().add(start.with(StepStatus.OK, Stored.text(Journal.shortId(holder)), FOREIGN)));
            others.removeIf(message -> message.run().equals(child.id()));
            others.add(new Message(row.workflow, row.id, null));
        }
        giveBack(new Save(row, save.chunk(), save.at(), null, null, free, others, save.pushes(), save.received()));
        return take(save.expiresAt(), save.newInput(), false);
    }

    /** The run that has the key of a child, which may be one that this run starts at the same time. */
    private @Nullable UUID holder(NewRun child, List<NewRun> others) {
        for (NewRun other : others) {
            if (other.workflow().equals(child.workflow()) && other.key().equals(child.key())) {
                return other.id();
            }
        }
        return backend.holder(child.workflow(), child.key());
    }

    // ---- steps ----

    /**
     * Executes nodes in order. Returns false if the run must wait before it can go on after them. {@code after} says whether
     * the run has done anything that comes after them.
     */
    private boolean walk(List<Node<I>> nodes, String prefix, Scope scope, BooleanSupplier after) {
        for (int i = 0; i < nodes.size(); i++) {
            if (end != null || scope.isStopped()) {
                throw stopped();
            }
            Node<I> node = nodes.get(i);
            String path = prefix + node.name;
            int resumes = replay == null ? 0 : replay.resumesAt.size();
            boolean done = switch (node.body) {
                case Call<I> call when call.pure() && call.batch() ->
                    looking() || isDone(nodes, prefix) || call(node, call, path, scope);
                case Call<I> call -> call(node, call, path, scope);
                case Await<I> await -> await(node, await, path, scope);
                case Child<I> child -> child(node, child, path, scope);
                case AwaitChild<I>(String start) -> join(node, prefix + start, path, scope);
                case When<I> when -> when(node, when, path, scope, later(nodes, i, prefix, after));
                case Fork<I> fork -> fork(node, fork, path, scope, later(nodes, i, prefix, after));
                case Patch<I> _ -> patch(node, path, prefix, scope, later(nodes, i, prefix, after));
            };
            Replayed replayed = replay;
            if (replayed != null) {
                if (!done && replayed.resumesAt.size() == resumes) {
                    resumeAt(replayed, path, later(nodes, i, prefix, after).getAsBoolean());
                } else if (done && node.output != null) {
                    Workflow.Key<?> output = node.output;
                    replayed.read(path, () -> scope.get(output));
                }
            }
            if (!done) {
                return false;
            }
        }
        return true;
    }

    /** Whether the activation only looks at what the journal has, and executes nothing. */
    boolean looking() {
        return undoables != null || replay != null;
    }

    /** Whether the activation looks for what can be undone. */
    boolean undoing() {
        return undoables != null;
    }

    int stepConcurrency() {
        return definition.options().stepConcurrency();
    }

    /** Says whether the run has done anything that comes after the node at {@code i}. */
    private BooleanSupplier later(List<Node<I>> nodes, int i, String prefix, BooleanSupplier after) {
        return () -> recorded(nodes.subList(i + 1, nodes.size()), prefix) || after.getAsBoolean();
    }

    /** Whether the journal has an entry of one of these nodes, or of a node in them. */
    private boolean recorded(List<Node<I>> nodes, String prefix) {
        List<String> paths = new ArrayList<>();
        pathsOf(nodes, prefix, paths);
        return !paths.isEmpty() && !row.journal().entries(entry -> {
            String step = Journal.stepOf(entry);
            return paths.stream().anyMatch(path -> step.equals(path) || step.startsWith(path + "/") || step.startsWith(path + "["));
        }).isEmpty();
    }

    /** The paths of nodes, and of the nodes in their patches, which have the same prefix. */
    private static <I> void pathsOf(List<Node<I>> nodes, String prefix, List<String> into) {
        for (Node<I> node : nodes) {
            into.add(prefix + node.name);
            if (node.body instanceof Patch<I>) {
                node.branches.forEach(branch -> pathsOf(branch, prefix, into));
            }
        }
    }

    /** A replay has got to a step that the run has not done. If it has done one after it, the code has changed before it. */
    private static void resumeAt(Replayed replayed, String path, boolean later) {
        replayed.resumesAt.add(path);
        if (later) {
            replayed.problems.add(new ReplayResult.Problem(ReplayResult.Kind.OUT_OF_ORDER, path, "The run has not done step '"
                + path + "', but it has done steps after it: it would do this one now. If it is new, put it in patched(...)"));
        }
    }

    private Halt stopped() {
        End first = end;
        return new Halt(first != null ? first : new Lost(new InterruptedException("The activation was stopped"), false));
    }

    /** Whether a branch of the run has got to the end of its nodes. If that is hard to tell, it has not. */
    private boolean isDone(List<Node<I>> nodes, String prefix) {
        Entry last = row.journal().get(prefix + nodes.getLast().name);
        return !prefix.isEmpty() && last != null && last.isDone()
            && !(nodes.getLast().body instanceof When<I> || nodes.getLast().body instanceof Patch<I>);
    }

    private static int branch(Entry entry) {
        return Integer.parseInt(entry.text());
    }

    private Scope.Encoded encoded(Entry entry) {
        return key -> entry.value() == null ? null
            : backend.values().decode("step '" + entry.path() + "' of run " + row.id, entry.value(), key.type().type());
    }

    private void observe(String path, StepOutcome what, long nanos) {
        backend.observer().onStepCompleted(row.workflow, row.id, path, what, nanos);
    }

    private static int millisSince(long started) {
        return (int) ((System.nanoTime() - started) / 1_000_000);
    }

    /** A test may want the run to start over from what it has recorded. */
    private void progressed() {
        progressed = true;
        if (backend.crashes(row)) {
            throw halt(root, new Retry(new VardeException("Simulated crash"), Duration.ZERO, 0));
        }
    }

    private Halt halt(Scope scope, End how) {
        synchronized (this) {
            if (end == null && !scope.isStopped()) {
                end = how;
            }
        }
        return new Halt(how);
    }

    boolean call(Node<I> node, Call<I> call, String path, Scope scope) {
        Entry entry = row.journal().get(path);
        if (entry != null && entry.status() == StepStatus.FAILED) {
            throw new StepFailedException(path, path, Objects.requireNonNullElse(WorkflowError.parse(entry.text()), WorkflowError.UNKNOWN));
        }
        if (entry != null && entry.isDone()) {
            if (node.output != null && entry.value() != null) {
                scope.put(node.output.slot(), encoded(entry));
            }
            row.journal().valuesOf(path).forEach(value -> scope.put(value.path().substring(path.length() + 1), encoded(value)));
            if (entry.status() == StepStatus.OK) {
                undoable(node, path, path, scope);
            }
            observe(path, StepOutcome.SKIPPED, 0);
            return true;
        }
        if (looking()) {
            return false;
        }
        if (!call.pure()) {
            save(); // what the run has done must be safe before it does more
        }
        Visit<I> visit = new Visit<>(this, path, scope, call.pure());
        if (call.batch()) {
            List<Visit<I>> group = batch.meet(node.order, visit);
            if (!group.isEmpty()) {
                try {
                    execute(node, call, group.stream().filter(v -> !v.isStopped()).toList());
                } finally {
                    batch.done(group);
                }
            }
        } else {
            execute(node, call, List.of(visit));
        }
        settle(node, call, visit, scope);
        return true;
    }

    boolean isHalted() {
        return end != null;
    }

    /** Runs the code of a step for some runs, and gives each its result or failure. */
    private void execute(Node<I> node, Call<I> call, List<Visit<I>> visits) {
        if (visits.isEmpty()) {
            return;
        }
        long started = System.nanoTime();
        batch.permits.acquireUninterruptibly();
        try {
            if (!call.pure()) {
                visits.forEach(visit -> backend.beforeStep(visit.activation.row, visit.path));
                backend.reached("before step '%s'", visits.getFirst().path);
            }
            if (call.sql()) {
                transact(node, call, visits);
                backend.reached("after step '%s' was committed", visits.getFirst().path);
            } else {
                invoke(node, call, null, visits);
            }
        } catch (Throwable t) {
            visits.forEach(visit -> visit.failure = t);
        } finally {
            batch.permits.release();
            visits.forEach(visit -> visit.durationMs = Math.max(visit.durationMs, millisSince(started)));
        }
        Visit<I> first = visits.getFirst();
        if (call.sql() && visits.size() > 1 && first.failure != null) {
            for (Visit<I> visit : visits) { // so that it fails only for the one that is to blame
                visit.failure = null;
                execute(node, call, List.of(visit));
            }
        } else if (first.failure instanceof NotSaved && RunStore.KEY_TAKEN.equals(RunStore.sqlState(first.failure))) {
            try {
                first.activation.save(); // which takes over the runs that have the keys of its children
                first.failure = null;
                execute(node, call, visits);
            } catch (Halt halt) {
                first.failure = halt;
            }
        }
    }

    private void invoke(Node<I> node, Call<I> call, @Nullable Connection connection, List<Visit<I>> visits) throws Exception {
        long started = System.nanoTime();
        List<Run<I>> runs = List.copyOf(visits);
        CallableOp<@Nullable Object, Exception> code = () -> call.code().run(connection, runs, batch.context);
        CallableOp<@Nullable Object, Exception> shared =
            () -> backend.<@Nullable Object, Exception>withHeaders(sharedHeaders(visits), code);
        Object result = this.<@Nullable Object>user(visits.getFirst(), !call.batch(), node.timeout, call.batch() ? shared : code);
        if (!call.pure()) {
            backend.reached(call.sql() ? "after the code of step '%s', before its transaction was committed"
                : "after the code of step '%s', before its result was saved", visits.getFirst().path);
        }
        for (Visit<I> visit : visits) {
            visit.result = call.batch() ? result == null ? null : ((Map<?, ?>) result).get(visit.id()) : result;
            visit.executed = true;
            visit.durationMs = millisSince(started);
        }
    }

    /** The headers that have the same value for all runs. A step for several runs must not push with those of one of them. */
    private Map<String, String> sharedHeaders(List<Visit<I>> visits) {
        Map<String, String> shared = new HashMap<>(row.headers);
        visits.forEach(visit -> shared.entrySet().removeIf(
            header -> !header.getValue().equals(visit.activation.row.headers.get(header.getKey()))));
        return shared;
    }

    /** Runs a step's SQL and records the step for its runs in one transaction. */
    private void transact(Node<I> node, Call<I> call, List<Visit<I>> visits) throws Exception {
        List<Visit<I>> sorted = visits.stream().sorted(Comparator.comparing(Visit::id)).toList();
        List<Visit<I>> locked = new ArrayList<>();
        List<List<Entry>> entries = new ArrayList<>();
        List<Save> saves = new ArrayList<>();
        List<Integer> failures = new ArrayList<>();
        try {
            backend.transact((connection, save) -> {
                invoke(node, call, connection, visits);
                for (Visit<I> visit : sorted) {
                    entries.add(visit.activation.entries(node, visit));
                    visit.activation.lock(true);
                    locked.add(visit);
                    visit.activation.stage(entries.getLast(), visit.pushes);
                    failures.add(visit.activation.row.failures);
                    saves.add(visit.activation.take(null, null, true));
                }
                try {
                    save.accept(saves);
                } catch (VardeException e) {
                    throw new NotSaved(e);
                }
                return null;
            });
            for (int i = 0; i < saves.size(); i++) {
                sorted.get(i).activation.saved(saves.get(i));
                sorted.get(i).recorded = true;
            }
        } catch (Throwable t) {
            for (int i = 0; i < saves.size(); i++) {
                sorted.get(i).activation.giveBack(saves.get(i));
                sorted.get(i).activation.row.journal().remove(entries.get(i));
                sorted.get(i).activation.row.failures = failures.get(i); // or a commit that fails would never use up the attempts
            }
            throw t;
        } finally {
            locked.forEach(visit -> visit.activation.unlock());
        }
    }

    private List<Entry> entries(Node<I> node, Visit<I> visit) {
        Instant now = now();
        String what = "step '" + visit.path + "' of workflow '" + row.workflow + "'";
        List<Entry> entries = new ArrayList<>();
        entries.add(new Entry(visit.path, node.event(), StepStatus.OK, now, visit.durationMs, node.source,
            node.output == null || visit.result == null ? null
                : backend.values().encode(what, visit.result, node.output.type().type()), null));
        visit.registered.forEach((key, value) -> entries.add(new Entry(visit.path + Journal.VALUE + key.slot(), node.event(),
            StepStatus.OK, now, backend.values().encode("'" + key + "' of " + what, value, key.type().type()))));
        return entries;
    }

    /** Records a step, or decides what follows from its failure. */
    private void settle(Node<I> node, Call<I> call, Visit<I> visit, Scope scope) {
        if (visit.failure == null && !visit.executed) {
            throw stopped();
        }
        if (visit.failure == null && !visit.recorded) {
            try {
                if (node.output == null && visit.result instanceof WorkflowDecision decision
                    && !(decision instanceof WorkflowDecision.Continue)) {
                    if (decision instanceof WorkflowDecision.Complete) {
                        stage(entries(node, visit), visit.pushes);
                    }
                    throw halt(scope, new Decided(decision));
                }
                if (!(call.pure() && call.batch())) {
                    stage(entries(node, visit), visit.pushes);
                    visit.recorded = true;
                }
            } catch (CheckpointException e) {
                visit.failure = e;
            }
        }
        if (visit.failure != null) {
            observe(visit.path, StepOutcome.FAILED, visit.durationMs * 1_000_000L);
            if (node.source != null) {
                Halt again = again(visit, node, visit.failure);
                if (again != null) {
                    throw again;
                }
                WorkflowError error = WorkflowError.of(visit.failure);
                stage(new Entry(visit.path, node.event(), StepStatus.FAILED, now(), visit.durationMs, node.source,
                    Stored.text(error.json()), null));
                progressed();
                throw new StepFailedException(visit.path, visit.path, error);
            }
            Halt halt = failed(visit, node, visit.failure);
            if (halt != null) {
                throw halt;
            }
            stage(new Entry(visit.path, node.event(), StepStatus.SKIPPED, now(), null));
            progressed();
            return;
        }
        if (node.output != null && visit.result != null) {
            visit.scope.put(node.output.slot(), visit.result);
        }
        scope.putAll(visit.scope);
        if (visit.recorded) {
            observe(visit.path, StepOutcome.SUCCEEDED, visit.durationMs * 1_000_000L);
            progressed();
        }
    }

    /** Runs a function of the workflow that may run again in the next activation. */
    private <R> @Nullable R evaluate(Visit<I> visit, CallableOp<@Nullable R, Exception> code) {
        try {
            return user(visit, true, null, code);
        } catch (Throwable t) {
            Halt halt = failed(visit, null, t);
            if (halt != null) {
                throw halt;
            }
            throw new IllegalStateException(t);
        }
    }

    /** Runs code of the application on this thread. {@code alone} is code for one run, which can be stopped for it. */
    private <R extends @Nullable Object> R user(Visit<I> visit, boolean alone, @Nullable Duration timeout, CallableOp<R, Exception> code)
        throws Exception {
        CallableOp<R, Exception> guarded = () -> (alone ? visit.scope : batch.scope).running(
            () -> TopicScope.callWithoutStaging(REFUSAL, () -> within(timeout, code)));
        if (!alone) {
            return guarded.call();
        }
        try (WorkflowObserver.Scope scope = backend.observer().openStepScope(row.workflow, row.id, visit.path)) {
            try {
                return Workflow.withIdempotencyKey(visit.idempotencyKey(), guarded);
            } catch (Throwable t) {
                scope.onError(t);
                throw t;
            }
        }
    }

    /** Runs code on this thread, and interrupts it when its time is up. */
    private static <R extends @Nullable Object> R within(@Nullable Duration timeout, CallableOp<R, Exception> code) throws Exception {
        if (timeout == null) {
            return code.call();
        }
        Thread thread = Thread.currentThread();
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<@Nullable Void> clock = new CompletableFuture<>();
        CompletableFuture<Void> alarm = clock.completeOnTimeout(null, timeout.toNanos(), TimeUnit.NANOSECONDS).thenRun(() -> {
            if (running.getAndSet(false)) {
                thread.interrupt();
            }
        });
        try {
            return code.call();
        } catch (Exception e) {
            if (running.get()) {
                throw e;
            }
            TimeoutException late = new TimeoutException("The step took longer than " + timeout);
            late.initCause(e);
            throw late;
        } finally {
            if (running.getAndSet(false)) {
                clock.cancel(false);
            } else {
                alarm.join();
                Thread.interrupted(); // the interrupt was only for this code
            }
        }
    }

    /** Ends the activation for a failure that is not the last one of a step, or not one of the step's. Else returns null. */
    private @Nullable Halt again(Visit<I> visit, @Nullable Node<I> node, Throwable error) {
        if (error instanceof Halt halt) {
            return halt;
        }
        if (visit.scope.isStopped()) {
            return stopped();
        }
        if (error instanceof NotSaved) {
            return halt(visit.scope, lost(error));
        }
        if (error instanceof CheckpointException) {
            return halt(visit.scope, new Stuck(error));
        }
        if (error instanceof StepWatch.FailedOnPurpose) {
            return null;
        }
        RetryPolicy policy = node != null && node.retry != null ? node.retry : definition.options().retryPolicy();
        FailureKind kind = policy.classify(error);
        int failures = progressed ? 0 : row.failures;
        if (backend.retries()
            && (kind == FailureKind.NOT_COUNTED || (kind == FailureKind.COUNTED && failures + 1 < policy.maxAttempts()))) {
            return halt(visit.scope, new Retry(error, backoff(policy, failures + 1),
                kind == FailureKind.COUNTED ? failures + 1 : failures));
        }
        return null;
    }

    /** What follows from a failure. Returns null if the error handler of the step lets the run go on. */
    private @Nullable Halt failed(Visit<I> visit, @Nullable Node<I> node, Throwable error) {
        Halt again = again(visit, node, error);
        if (again != null) {
            return again;
        }
        WorkflowError what = WorkflowError.of(error);
        WorkflowDecision decision = WorkflowDecision.fail(error);
        if (node != null && node.errorHandler != null) {
            Workflow.RunErrorHandler<I> handler = node.errorHandler;
            try {
                decision = user(visit, true, null, () -> handler.handle(visit, batch.context, what));
            } catch (Throwable t) {
                t.addSuppressed(error);
                decision = WorkflowDecision.fail(t);
            }
        }
        return decision instanceof WorkflowDecision.Continue ? null : halt(visit.scope, new Decided(decision));
    }

    private static Duration backoff(RetryPolicy policy, int attempt) {
        double ms = Math.min((double) policy.maxDelay().toMillis(),
             policy.initialDelay().toMillis() * Math.pow(policy.multiplier(), attempt - 1));
        return Duration.ofMillis(Math.round(ms * (1 + policy.jitter() * ThreadLocalRandom.current().nextDouble(-1, 1))));
    }

    // ---- waiting ----

    boolean await(Node<I> node, Await<I> await, String path, Scope scope) {
        Entry entry = row.journal().get(path);
        if (entry == null || !entry.isDone()) {
            if (looking()) {
                Replayed replayed = replay;
                if (replayed != null) {
                    await.signals().forEach(expected -> replayed.awaitedSignals.add(expected.signal()));
                }
                return false;
            }
            Visit<I> visit = new Visit<>(this, path, scope, true);
            entry = signalled(node, await, visit);
            if (entry == null) {
                Entry pending = row.journal().get(path);
                Workflow.RunStep<I, Instant> deadline = await.deadline();
                Instant due = pending != null ? pending.deadline() : deadline == null ? null
                    : evaluate(visit, () -> Objects.requireNonNull(deadline.run(visit, batch.context), "deadline"));
                if (due == null) {
                    return false;
                }
                if (due.isAfter(now())) {
                    if (pending == null) {
                        wakeAt(path, node.event(), due, node.source);
                    }
                    return false;
                }
                entry = timedOut(node, await, visit, due);
            }
            stage(entry);
            observe(path, StepOutcome.SUCCEEDED, 0);
            progressed();
        } else {
            observe(path, StepOutcome.SKIPPED, 0);
        }
        restore(node, await, entry, scope);
        return true;
    }

    /** Takes the oldest signal that ends a wait. */
    private @Nullable Entry signalled(Node<I> node, Await<I> await, Visit<I> visit) {
        for (Entry signal : row.journal().openSignals()) {
            for (Expected<I> expected : await.signals()) {
                if (expected.signal().equals(signal.name()) && Boolean.TRUE.equals(evaluate(visit,
                        () -> expected.filter().test(visit, payload(signal, expected)))) && row.journal().take(signal)) {
                    return new Entry(visit.path, node.event(), StepStatus.OK, now(), 0, node.source, null, signal.path());
                }
            }
        }
        return null;
    }

    private @Nullable Object payload(Entry signal, Expected<I> expected) {
        return signal.value() == null ? null
            : backend.values().decode("signal '" + expected.signal() + "' to run " + row.id, signal.value(), expected.type());
    }

    private Entry timedOut(Node<I> node, Await<I> await, Visit<I> visit, Instant due) {
        Workflow.RunStep<I, WorkflowDecision> handler = node.onTimeout;
        if (handler != null) {
            WorkflowDecision decision = evaluate(visit, () -> handler.run(visit, batch.context));
            if (decision != null && !(decision instanceof WorkflowDecision.Continue)) {
                throw halt(visit.scope, new Decided(decision));
            }
        }
        return new Entry(visit.path, node.event(), await.signals().isEmpty() ? StepStatus.OK : StepStatus.TIMED_OUT, now(),
            0, node.source, Stored.text(String.valueOf(due.toEpochMilli())), null);
    }

    private void restore(Node<I> node, Await<I> await, Entry entry, Scope scope) {
        if (node.output == null) {
            return;
        }
        Entry signal = entry.ref() == null ? null : row.journal().get(entry.ref());
        if (node.event() != EventKind.WAIT_ANY) {
            if (signal != null && signal.value() != null) {
                scope.put(node.output.slot(), encoded(signal));
            }
        } else if (signal == null) {
            scope.put(node.output.slot(), new WaitResult.TimedOut(entry.deadline()));
        } else {
            Expected<I> expected = await.signals().stream().filter(e -> e.signal().equals(signal.name())).findFirst()
                .orElseThrow(() -> new CheckpointException("The step '" + node.name + "' got the signal '" + signal.name()
                    + "', which it no longer waits for. Add it back, or change the step under patched()."));
            scope.put(node.output.slot(), (Scope.Encoded) _ -> new WaitResult.Signalled(expected.signal(), payload(signal, expected)));
        }
    }

    // ---- children ----

    boolean child(Node<I> node, Child<I> child, String path, Scope scope) {
        String startPath = child.awaited() ? path + "/start" : path;
        Entry begun = row.journal().get(startPath);
        if (begun == null || !begun.isDone()) {
            if (looking()) {
                return false;
            }
            Visit<I> visit = new Visit<>(this, path, scope, true);
            ChildOptions options = child.options();
            start(startPath, node.source, Objects.requireNonNull(evaluate(visit, () -> NewRun.of(backend, child.workflow(),
                Objects.requireNonNullElseGet(options.businessKey(), () -> pathInRun(path)), options.startOptions(),
                child.input().run(visit, batch.context), row, options.onParentCancel() == OnParentCancel.PROPAGATE))));
            observe(startPath, StepOutcome.SUCCEEDED, 0);
            progressed();
        } else if (!child.awaited()) {
            undoable(node, path, path, scope);
        }
        return !child.awaited() || join(node, startPath, path, scope);
    }

    private synchronized void start(String path, @Nullable String source, NewRun child) {
        children.add(child);
        messages.addAll(child.firstMessages(null));
        row.journal().add(new Entry(path, EventKind.CHILD_START, StepStatus.OK, child.createdAt(), 0,
            Objects.requireNonNullElse(source, child.workflow()),
            Stored.text(Journal.shortId(child.id())), null));
    }

    boolean join(Node<I> node, String startPath, String path, Scope scope) {
        Entry start = row.journal().get(startPath);
        if (start == null) {
            return false;
        }
        Entry result = row.journal().get(Journal.childPath(start.text()));
        if (result == null && FOREIGN.equals(start.ref())) {
            result = lookUp(path, start.text());
        }
        if (result == null) {
            return false;
        }
        if (result.status() == StepStatus.OK) {
            if (node.output != null) {
                scope.put(node.output.slot(), encoded(result));
            }
            undoable(node, result.path(), path, scope);
        } else if (node.source != null) {
            throw new StepFailedException(path, result.path(),
                new WorkflowError(WorkflowFailedException.class.getName(), result.text(), null));
        } else if (!looking()) {
            throw halt(scope, new Decided(new WorkflowDecision.Fail(
                new WorkflowError(WorkflowFailedException.class.getName(), result.text(), null))));
        }
        return true;
    }

    private @Nullable Entry lookUp(String path, String child) {
        Entry result = backend.result(Journal.longId(child));
        if (result != null) {
            stage(result);
        } else if (!looking()) {
            Entry poll = row.journal().get(path + "/poll");
            if (poll == null || !poll.deadline().isAfter(now())) {
                wakeAt(path + "/poll", EventKind.TIMER, now().plus(CHILD_POLL), null);
            }
        }
        return result;
    }

    // ---- branches ----

    private boolean when(Node<I> node, When<I> when, String path, Scope scope, BooleanSupplier after) {
        Entry entry = row.journal().get(path);
        if (entry == null) {
            if (looking()) {
                return false;
            }
            Visit<I> visit = new Visit<>(this, path, scope, true);
            boolean holds = Boolean.TRUE.equals(evaluate(visit, () -> when.condition().run(visit, batch.context)));
            entry = new Entry(path, EventKind.BRANCH, StepStatus.OK, now(), Stored.text(holds ? "0" : "1"));
            stage(entry);
        }
        return walk(node.branches.get(branch(entry)), node.branchPrefix(path, branch(entry)), scope, after);
    }

    /**
     * Takes the first branch if the run has done nothing that comes after the patch, and else the second: the run had gone
     * past it before the code changed. The journal keeps the choice.
     */
    private boolean patch(Node<I> node, String path, String prefix, Scope scope, BooleanSupplier after) {
        Entry entry = row.journal().get(path);
        if (entry == null) {
            if (undoables != null) {
                return false;
            }
            boolean past = recorded(node.branches.get(0), prefix) || recorded(node.branches.get(1), prefix)
                || after.getAsBoolean();
            entry = new Entry(path, EventKind.BRANCH, StepStatus.OK, now(), Stored.text(past ? "1" : "0"));
            stage(entry);
        }
        int branch = branch(entry);
        if (replay != null) {
            replay.patches.put(path, branch == 0);
        }
        return walk(node.branches.get(branch), prefix, scope, after);
    }

    private boolean fork(Node<I> node, Fork<I> fork, String path, Scope scope, BooleanSupplier after) {
        Items<I> items = fork.items();
        Entry entry = row.journal().get(path);
        if (items != null && entry != null && !looking()) {
            collect(items, path, branch(entry), scope);
            return true;
        }
        List<?> values = items == null ? node.branches : items(items, path, scope);
        if (values == null) {
            return false;
        }
        int count = values.size();
        List<Scope> scopes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Scope own = items == null && !fork.race() ? scope : new Scope(scope);
            if (items != null && values.get(i) != null) {
                own.put(items.item().slot(), values.get(i));
            }
            scopes.add(own);
        }
        IntPredicate branch = i -> walk(node.branches.get(items == null ? i : 0), node.branchPrefix(path, i), scopes.get(i), after);
        int result;
        if (entry == null && !looking()) {
            int atOnce = items == null ? count
                : Math.min(count, node.concurrency > 0 ? node.concurrency : definition.options().stepConcurrency());
            result = count == 0 ? 0 : branches(branch, scopes, fork.race(), node.concurrency > 0, atOnce);
            if (result < 0) {
                return false;
            }
            stage(new Entry(path, EventKind.PARALLEL, StepStatus.OK, now(), Stored.text(String.valueOf(result))));
        } else {
            for (int i = 0; i < count; i++) {
                // A branch that lost a race has nothing to give, but steps to undo. A replay leaves it: it stopped where it was
                if (undoables != null || !fork.race() || entry == null || i == branch(entry)) {
                    boolean _ = branch.test(i);
                }
            }
            if (entry == null) {
                return false;
            }
            result = branch(entry);
        }
        if (fork.race()) {
            scope.putAll(scopes.get(result));
        }
        if (items != null) {
            collect(items, path, result, scope);
        }
        return true;
    }

    /** The items of a loop, which stay the same once the loop has begun. */
    private @Nullable List<?> items(Items<I> items, String path, Scope scope) {
        String itemsPath = path + "/items";
        Type listType = TypeRef.listOf(items.item().type().type()).type();
        Entry entry = row.journal().get(itemsPath);
        if (entry != null && entry.value() != null) {
            return (List<?>) backend.values().decode("items of step '" + path + "' of run " + row.id, entry.value(), listType);
        }
        if (looking()) {
            return null;
        }
        Visit<I> visit = new Visit<>(this, itemsPath, scope, true);
        return evaluate(visit, () -> {
            List<?> values = Objects.requireNonNullElse(items.items().run(visit, batch.context), List.of());
            stage(new Entry(itemsPath, EventKind.STEP, StepStatus.OK, now(),
                backend.values().encodeExactly("items of step '" + path + "'", values, listType)));
            return values;
        });
    }

    private void collect(Items<I> items, String path, int count, Scope scope) {
        Workflow.Key<?> results = items.results();
        if (results != null) {
            Workflow.Key<?> element = Workflow.Key.of(Node.MAPPER,
                TypeRef.ofType(((ParameterizedType) results.type().type()).getActualTypeArguments()[0]));
            scope.put(results.slot(), (Scope.Encoded) _ -> IntStream.range(0, count).<@Nullable Object>mapToObj(i ->
                encoded(Objects.requireNonNull(row.journal().get(path + "[" + i + "]/" + Node.MAPPER))).decode(element)).toList());
        }
    }

    /**
     * Executes branches at the same time, on threads that take the next one when they have completed one. Returns -1 if the
     * run must wait, or else the branch that won the race or the number of branches. {@code limited} says that a branch
     * that waits counts as one that executes.
     */
    private int branches(IntPredicate branch, List<Scope> scopes, boolean race, boolean limited, int threads) {
        int count = scopes.size();
        AtomicInteger next = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger winner = new AtomicInteger(-1);
        Runnable work = () -> {
            for (int i = next.getAndIncrement(); i < count; i = next.getAndIncrement()) {
                try {
                    if (branch.test(i)) {
                        completed.incrementAndGet();
                        if (race && winner.compareAndSet(-1, i)) {
                            Scope won = scopes.get(i);
                            scopes.stream().filter(scope -> !scope.equals(won)).forEach(Scope::stop);
                        }
                    } else if (limited) {
                        return;
                    }
                } catch (Halt _) {
                    return;
                } catch (CheckpointException e) {
                    halt(scopes.get(i), new Stuck(e));
                } catch (Throwable t) {
                    halt(scopes.get(i), new Lost(t, false));
                }
            }
        };
        AtomicInteger working = new AtomicInteger(threads);
        CompletableFuture<Boolean> done = new CompletableFuture<>();
        batch.enter(threads - 1); // this thread waits for them, so it does not count
        for (int i = 0; i < threads; i++) {
            Thread.ofVirtual().name("varde-workflow-" + row.workflow).start(() -> {
                try {
                    threadContext.accept(work);
                } finally {
                    if (working.decrementAndGet() == 0) {
                        done.complete(true); // the waiting thread moves on in the place of this one
                    } else {
                        batch.leave();
                    }
                }
            });
        }
        done.join();
        if (end != null || batch.scope.isStopped()) {
            throw stopped();
        }
        return race ? winner.get() : completed.get() == count ? count : -1;
    }
}
