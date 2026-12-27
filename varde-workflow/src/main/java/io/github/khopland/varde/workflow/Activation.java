package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.RetryPolicy.FailureKind;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Journal.Chunk;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import io.github.khopland.varde.workflow.WorkflowObserver.ActivationOutcome;
import io.github.khopland.varde.workflow.WorkflowObserver.StepOutcome;
import java.lang.ScopedValue.CallableOp;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes a run from a message that it got to where it must wait again, fails or finishes. It runs the method of the
 * workflow from the top: a step that the journal has only gives its value back.
 */
final class Activation<I, O> {

    private static final Logger log = LoggerFactory.getLogger(Activation.class);
    private static final Duration CHILD_POLL = Duration.ofSeconds(30);
    /** Marks a child that has another parent, so that nobody tells this run when it finishes. */
    static final String FOREIGN = "foreign";
    /** Marks the failure of a step that made the method fail, rather than one that it caught. */
    static final String UNCAUGHT = "uncaught";
    private static final String REFUSAL =
        "in workflow code: write on the connection of a transact(...) step, which commits exactly once";

    /** How the activation ends. */
    sealed interface End {}

    private enum Quiet implements End {
        /** The run waits for something. */
        WAITING,
        /** The run cannot execute now. It only keeps the message. */
        RESTING
    }

    private record Completed(@Nullable Object output) implements End {}

    /** What the run has done is undone first. */
    private record Failing(WorkflowError error) implements End {}

    private record StartingOver(@Nullable Object input) implements End {}

    private record Retry(Throwable cause, Duration delay, int failures) implements End {}

    private record Stuck(Throwable cause) implements End {}

    /** Nothing more can be saved, so the message must be handled again. */
    private record Lost(Throwable cause, boolean fenced) implements End {}

    /** Leaves the method. An error, so that a method that catches exceptions around its steps lets it through. */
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

    private record Undoable(String name, Flow.Action undo, String path, Scope scope) {}

    /** What a transaction was to save, to take it back if it is not committed. */
    private record Unsure(Entry entry, Save save, int failures) {}

    final RunRow row;
    private final WorkflowDefinition<I, O> definition;
    private final Backend backend;
    private final Batch batch;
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
    private @Nullable Map<String, Undoable> undoables;
    private ActivationOutcome outcome = ActivationOutcome.SKIPPED;
    /** What a replay finds. Null unless the activation only goes through what the journal has, to check the code. */
    private @Nullable Replayed replay;

    /** What the journal had when the activation began, by what comes before the names of the steps. */
    private Map<String, List<Entry>> recorded = Map.of();

    /** What a replay has found so far. */
    private static final class Replayed {
        final List<String> resumesAt = new ArrayList<>();
        final Map<String, Boolean> patches = new LinkedHashMap<>();
        final List<ReplayResult.Problem> problems = new ArrayList<>();
        final Set<String> awaitedSignals = new java.util.LinkedHashSet<>();
    }

    /** {@code threadContext} runs code with the logging and tracing context of the activation. */
    Activation(WorkflowDefinition<I, O> definition, RunRow row, Backend backend, Batch batch, Consumer<Runnable> threadContext) {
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
    private String pathInRun(String path) {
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
                return new Failing(Objects.requireNonNullElse(row.error, WorkflowError.UNKNOWN));
            }
            if (row.cancelRequested) {
                backend.cancelChildren(row).forEach(messages::add);
                return new Failing(WorkflowError.UNKNOWN);
            }
            row.status = RunStatus.RUNNING;
            return end(follow(root));
        } catch (Halt halt) {
            End first = end;
            return first != null ? first : halt.end;
        } catch (CheckpointException e) {
            return new Stuck(e);
        }
    }

    /**
     * Goes through what the journal has with this code, and executes nothing. It ends where the run would go on, and says
     * what in the journal this code cannot read or does not have.
     */
    ReplayResult replay() {
        Replayed replayed = look();
        return new ReplayResult(row.id, row.workflow, row.key, row.status, List.copyOf(replayed.resumesAt),
            Collections.unmodifiableMap(replayed.patches), replayed.problems.stream().distinct().toList());
    }

    /** The signals that the run waits for, as far as this code can tell. */
    Set<String> awaitedSignals() {
        return Set.copyOf(look().awaitedSignals);
    }

    private Replayed look() {
        Replayed replayed = new Replayed();
        replay = replayed;
        try {
            try {
                input();
            } catch (RuntimeException e) {
                replayed.problems.add(new ReplayResult.Problem(ReplayResult.Kind.UNREADABLE, "input", String.valueOf(e.getMessage())));
                return replayed;
            }
            if (follow(root) instanceof Strand.Thrown<@Nullable O> thrown && thrown.cause() instanceof Error error) {
                throw error;
            }
        } catch (CheckpointException e) {
            replayed.problems.add(new ReplayResult.Problem(ReplayResult.Kind.UNREADABLE, "", String.valueOf(e.getMessage())));
        } finally {
            replay = null;
        }
        return replayed;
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
                case Completed(Object output) -> finish(RunStatus.COMPLETED, backend.values().encodeExactly(
                    "output of workflow '" + row.workflow + "'", output, definition.descriptor().outputType().type()));
                case Failing(WorkflowError error) -> fail(error);
                case StartingOver(Object next) -> startOver(next);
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

    // ---- the method ----

    /** Runs the method of the workflow, from what the journal has to where it ends or must wait. */
    private Strand.Outcome<@Nullable O> follow(Scope scope) {
        WorkflowHandler<I, O> handler = definition.handler();
        I input = input();
        Map<String, List<Entry>> all = new HashMap<>();
        for (Entry entry : row.journal().entries()) {
            if (!entry.path().startsWith("/")) {
                all.computeIfAbsent(entry.path().substring(0, entry.path().lastIndexOf('/') + 1), _ -> new ArrayList<>()).add(entry);
            }
        }
        recorded = all;
        Instant created = Instant.ofEpochMilli(row.id.getMostSignificantBits() >>> 16);
        return new Strand(this, "", scope, created).<@Nullable O>follow(flow -> handler.run(input, flow));
    }

    private End end(Strand.Outcome<@Nullable O> outcome) {
        End first = end;
        if (first != null) {
            return first;
        }
        return switch (outcome) {
            case Strand.Halted<@Nullable O> halted -> halted.halt().end;
            case Strand.Done<@Nullable O> done -> new Completed(done.value());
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
                yield new Failing(t instanceof StepFailedException e ? e.error() : WorkflowError.of(t));
            }
        };
    }

    /** The code or the node is broken, rather than that the method wants the run to fail. So nothing is undone. */
    private Halt broken(Throwable error) {
        Halt again = again(root, null, error);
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

    Halt startOver(Scope scope, @Nullable Object nextInput) {
        return halt(scope, new StartingOver(nextInput));
    }

    boolean patched(String path, boolean isNew) {
        Replayed replayed = replay;
        if (replayed != null) {
            replayed.patches.put(path, isNew);
        }
        return isNew;
    }

    void expect(String signal, Class<?> type) {
        definition.signals().put(signal, type);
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
        for (Undoable undoable : undoables()) {
            row.status = RunStatus.COMPENSATING;
            save();
            String path = "comp/" + undoable.path();
            long started = System.nanoTime();
            try {
                backend.reached("before undoing step '%s'", undoable.path());
                this.<@Nullable Object>user(undoable.scope(), path, null, () -> {
                    undoable.undo().run();
                    return null;
                });
                backend.reached("after undoing step '%s', before that was saved", undoable.path());
            } catch (Throwable t) {
                Halt halt = failed(undoable.scope(), t);
                if (halt.end instanceof Failing) {
                    row.error = new WorkflowError(t.getClass().getName(), "Compensation '" + undoable.name() + "' failed: "
                        + t.getMessage() + (row.error == null ? "" : ". The run had failed with " + row.error),
                        WorkflowError.of(t).stackTrace());
                    return giveUp(RunStatus.COMPENSATION_FAILED, ActivationOutcome.COMPENSATION_FAILED, t);
                }
                throw halt;
            }
            stage(new Entry("/" + path, EventKind.COMPENSATION, StepStatus.OK, now(), millisSince(started),
                undoable.name(), null, null));
            progressed = true;
        }
        return finish(row.cancelRequested ? RunStatus.CANCELLED : RunStatus.FAILED, null);
    }

    /** Goes through what the run has done, to find what can be undone. */
    private List<Undoable> undoables() {
        Map<String, Undoable> found = new HashMap<>();
        undoables = found;
        Strand.Outcome<@Nullable O> outcome = follow(new Scope(batch.scope));
        if (end != null) {
            throw stopped();
        }
        if (outcome instanceof Strand.Thrown<@Nullable O> thrown && thrown.cause() instanceof Error error) {
            throw broken(error); // or it might leave out what comes later
        }
        return row.journal().entries().reversed().stream().map(entry -> found.get(entry.path())).filter(Objects::nonNull)
            .filter(undoable -> row.journal().get("/comp/" + undoable.path()) == null).toList();
    }

    void undoable(String name, Flow.Action undo, String path, Scope scope) {
        if (undoables != null) {
            undoables.put(path, new Undoable(name, undo, path, scope));
        }
    }

    // ---- saving ----

    synchronized void stage(Entry entry) {
        row.journal().add(entry);
    }

    private synchronized void stage(Entry entry, List<TaskDraft<?>> drafts) {
        row.journal().add(entry);
        pushes.addAll(drafts);
    }

    /** Wakes the run at a time, which the journal has as the end of something pending. */
    private synchronized void wakeAt(String path, EventKind kind, Instant time, @Nullable String source) {
        row.journal().add(new Entry(path, kind, StepStatus.PENDING, now(), 0, source,
            Stored.text(String.valueOf(time.toEpochMilli())), null));
        messages.add(Message.at(time, row.workflow, row.id));
    }

    void publish(Object state) {
        String name = SpecResolver.resolveName(state.getClass());
        stage(new Entry(Journal.statePath(name), EventKind.STATE, StepStatus.OK, now(),
            backend.values().encodeExactly("state '" + name + "'", state, state.getClass())));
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

    private Halt stopped() {
        End first = end;
        return new Halt(first != null ? first : new Lost(new InterruptedException("The activation was stopped"), false));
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

    private Supplier<@Nullable Object> recorded(Entry entry, @Nullable TypeRef<?> type) {
        return () -> entry.value() == null || type == null ? null
            : backend.values().decode("step '" + entry.path() + "' of run " + row.id, entry.value(), type.type());
    }

    /**
     * Does a step, unless the run has recorded it. Returns what it gives, or null if this only looks and the run has not done
     * the step.
     */
    @Nullable Supplier<@Nullable Object> step(Step step, Scope scope) {
        String path = step.path();
        Entry entry = row.journal().get(path);
        if (entry != null && entry.status() == StepStatus.FAILED) {
            throw new StepFailedException(path, path, Objects.requireNonNullElse(WorkflowError.parse(entry.text()), WorkflowError.UNKNOWN));
        }
        if (entry != null && entry.isDone()) {
            observe(path, StepOutcome.SKIPPED, 0);
            return recorded(entry, step.type());
        }
        if (looking()) {
            return null;
        }
        if (!step.isPure()) {
            save(); // what the run has done must be safe before it does more
        }
        Step.Attempt attempt = new Step.Attempt();
        execute(step, scope, attempt);
        settle(step, scope, attempt);
        return () -> attempt.result;
    }

    /** Runs the code of a step, which gives the attempt a result or a failure. */
    private void execute(Step step, Scope scope, Step.Attempt attempt) {
        long started = System.nanoTime();
        batch.permits.acquireUninterruptibly();
        try {
            if (!step.isPure()) {
                backend.beforeStep(row, step.path());
                backend.reached("before step '%s'", step.path());
            }
            if (step.sql()) {
                transact(step, scope, attempt);
                backend.reached("after step '%s' was committed", step.path());
            } else {
                invoke(step, scope, attempt, null);
            }
        } catch (Throwable t) {
            attempt.failure = t;
        } finally {
            batch.permits.release();
            attempt.durationMs = Math.max(attempt.durationMs, millisSince(started));
        }
        if (attempt.failure instanceof NotSaved && RunStore.KEY_TAKEN.equals(RunStore.sqlState(attempt.failure))) {
            try {
                save(); // which takes over the runs that have the keys of its children
                attempt.failure = null;
                execute(step, scope, attempt);
            } catch (Halt halt) {
                attempt.failure = halt;
            }
        }
    }

    private void invoke(Step step, Scope scope, Step.Attempt attempt, @Nullable Connection connection) throws Exception {
        long started = System.nanoTime();
        attempt.result = this.<@Nullable Object>user(scope, step.path(), step.options().timeout(),
            () -> step.code().run(connection, attempt));
        if (!step.isPure()) {
            backend.reached(step.sql() ? "after the code of step '%s', before its transaction was committed"
                : "after the code of step '%s', before its result was saved", step.path());
        }
        attempt.durationMs = millisSince(started);
    }

    /** Runs a step's SQL and records the step in one transaction. */
    private void transact(Step step, Scope scope, Step.Attempt attempt) throws Exception {
        AtomicBoolean locked = new AtomicBoolean();
        AtomicReference<@Nullable Unsure> unsure = new AtomicReference<>();
        try {
            backend.<@Nullable Object>transact((connection, save) -> {
                invoke(step, scope, attempt, connection);
                Entry entry = entry(step, attempt);
                locked.set(lock(true));
                stage(entry, attempt.pushes);
                int failures = row.failures;
                Save all = take(null, null, true);
                unsure.set(new Unsure(entry, all, failures));
                try {
                    save.accept(all);
                } catch (VardeException e) {
                    throw new NotSaved(e);
                }
                return null;
            });
            saved(Objects.requireNonNull(unsure.get()).save());
            attempt.recorded = true;
        } catch (Throwable t) {
            Unsure lost = unsure.get();
            if (lost != null) {
                giveBack(lost.save());
                row.journal().remove(lost.entry());
                row.failures = lost.failures(); // or a commit that fails would never use up the attempts
            }
            throw t;
        } finally {
            if (locked.get()) {
                unlock();
            }
        }
    }

    private Entry entry(Step step, Step.Attempt attempt) {
        Instant now = now();
        return new Entry(step.path(), step.kind(), StepStatus.OK, now, attempt.durationMs, step.source(),
            step.type() == null || attempt.result == null ? null : backend.values().encode(
                "step '" + step.path() + "' of workflow '" + row.workflow + "'", attempt.result, step.type().type()), null);
    }

    /** Records a step, or decides what follows from its failure. */
    private void settle(Step step, Scope scope, Step.Attempt attempt) {
        if (attempt.failure == null && !attempt.recorded) {
            try {
                stage(entry(step, attempt), attempt.pushes);
            } catch (CheckpointException e) {
                attempt.failure = e;
            }
        }
        long nanos = attempt.durationMs * 1_000_000L;
        if (attempt.failure != null) {
            observe(step.path(), StepOutcome.FAILED, nanos);
            Halt again = again(scope, step.options().retry(), attempt.failure);
            if (again != null) {
                throw again;
            }
            WorkflowError error = WorkflowError.of(attempt.failure);
            stage(new Entry(step.path(), step.kind(), StepStatus.FAILED, now(), attempt.durationMs, step.source(),
                Stored.text(error.json()), null));
            progressed();
            throw new StepFailedException(step.path(), step.path(), error);
        }
        observe(step.path(), StepOutcome.SUCCEEDED, nanos);
        progressed();
    }

    /** Runs something for a step that may run again in the next activation. */
    private <R extends @Nullable Object> R evaluate(Scope scope, String path, CallableOp<R, Exception> code) {
        try {
            return user(scope, path, null, code);
        } catch (Throwable t) {
            throw failed(scope, t);
        }
    }

    /** Runs code of the application on this thread. */
    private <R extends @Nullable Object> R user(Scope scope, String path, @Nullable Duration timeout, CallableOp<R, Exception> code)
        throws Exception {
        try (WorkflowObserver.Scope observed = backend.observer().openStepScope(row.workflow, row.id, path)) {
            try {
                return Workflow.withIdempotencyKey(row.workflow + "/" + pathInRun(path), () -> scope.running(
                    () -> TopicScope.callWithoutStaging(REFUSAL, () -> within(timeout, code))));
            } catch (Throwable t) {
                observed.onError(t);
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

    /**
     * Ends the activation for a failure that is not the last one of a step, or not one of the step's. Else returns null.
     * {@code own} is the policy of the step, if it has one.
     */
    private @Nullable Halt again(Scope scope, @Nullable RetryPolicy own, Throwable error) {
        if (error instanceof Halt halt) {
            return halt;
        }
        if (scope.isStopped()) {
            return stopped();
        }
        if (error instanceof NotSaved) {
            return halt(scope, lost(error));
        }
        if (error instanceof CheckpointException) {
            return halt(scope, new Stuck(error));
        }
        if (error instanceof StepWatch.FailedOnPurpose) {
            return null;
        }
        RetryPolicy policy = own != null ? own : definition.options().retryPolicy();
        FailureKind kind = policy.classify(error);
        int failures = progressed ? 0 : row.failures;
        if (backend.retries()
            && (kind == FailureKind.NOT_COUNTED || (kind == FailureKind.COUNTED && failures + 1 < policy.maxAttempts()))) {
            return halt(scope, new Retry(error, backoff(policy, failures + 1),
                kind == FailureKind.COUNTED ? failures + 1 : failures));
        }
        return null;
    }

    /** What follows from a failure that the method can't catch. */
    private Halt failed(Scope scope, Throwable error) {
        Halt again = again(scope, null, error);
        return again != null ? again : halt(scope, new Failing(WorkflowError.of(error)));
    }

    private static Duration backoff(RetryPolicy policy, int attempt) {
        double ms = Math.min((double) policy.maxDelay().toMillis(),
             policy.initialDelay().toMillis() * Math.pow(policy.multiplier(), attempt - 1));
        return Duration.ofMillis(Math.round(ms * (1 + policy.jitter() * ThreadLocalRandom.current().nextDouble(-1, 1))));
    }

    // ---- waiting ----

    /** Waits for the first of these signals, or until a time. Returns what came, or null if the run must wait. */
    @Nullable Supplier<@Nullable Object> await(
        String path, EventKind kind, List<Wait.Signal<?>> signals, @Nullable UnaryOperator<Instant> deadline, String source,
        Scope scope
    ) {
        Entry entry = row.journal().get(path);
        if (entry != null && entry.isDone()) {
            observe(path, StepOutcome.SKIPPED, 0);
            return came(entry, signals);
        }
        Replayed replayed = replay;
        if (replayed != null) {
            signals.forEach(signal -> replayed.awaitedSignals.add(signal.signalName()));
        }
        if (looking()) {
            return null;
        }
        Entry signal = take(path, signals, scope);
        Entry ended;
        if (signal != null) {
            ended = new Entry(path, kind, StepStatus.OK, now(), 0, source, null, signal.path());
        } else {
            Instant due = entry != null ? entry.deadline() : deadline == null ? null : deadline.apply(now());
            if (due == null) {
                return null;
            }
            if (due.isAfter(now())) {
                if (entry == null) {
                    wakeAt(path, kind, due, source);
                }
                return null;
            }
            ended = new Entry(path, kind, signals.isEmpty() ? StepStatus.OK : StepStatus.TIMED_OUT, now(), 0, source,
                Stored.text(String.valueOf(due.toEpochMilli())), null);
        }
        stage(ended);
        observe(path, StepOutcome.SUCCEEDED, 0);
        progressed();
        return came(ended, signals);
    }

    /** Takes the oldest signal that ends a wait. */
    private @Nullable Entry take(String path, List<Wait.Signal<?>> signals, Scope scope) {
        for (Entry signal : row.journal().openSignals()) {
            for (Wait.Signal<?> wanted : signals) {
                if (wanted.signalName().equals(signal.name())
                    && evaluate(scope, path, () -> wanted.accepts(payload(signal, wanted))) && row.journal().take(signal)) {
                    return signal;
                }
            }
        }
        return null;
    }

    private @Nullable Object payload(Entry signal, Wait.Signal<?> wanted) {
        return signal.value() == null ? null
            : backend.values().decode("signal '" + wanted.signalName() + "' to run " + row.id, signal.value(), wanted.signalType());
    }

    /** What a wait that is over gives: a {@link WaitResult} if it was for any of several, or else the signal. */
    private Supplier<@Nullable Object> came(Entry entry, List<Wait.Signal<?>> signals) {
        Entry signal = entry.ref() == null ? null : row.journal().get(entry.ref());
        if (signal == null) {
            return () -> entry.kind() == EventKind.WAIT_ANY ? new WaitResult.TimedOut(entry.deadline()) : null;
        }
        if (entry.kind() != EventKind.WAIT_ANY) {
            return () -> payload(signal, signals.getFirst());
        }
        Wait.Signal<?> wanted = signals.stream().filter(one -> one.signalName().equals(signal.name())).findFirst()
            .orElseThrow(() -> new CheckpointException("The step '" + entry.path() + "' got the signal '" + signal.name()
                + "', which it no longer waits for. Add it back, or change the step under patched()."));
        return () -> new WaitResult.Signalled(wanted.signalName(), payload(signal, wanted));
    }

    // ---- children ----

    /** Starts a child run, unless the run has. Returns false if this only looks and it has not. */
    boolean start(String path, WorkflowDescriptor<?, ?> workflow, ChildOptions options, @Nullable Object childInput, String source,
                  Scope scope) {
        Entry begun = row.journal().get(path);
        if (begun != null && begun.isDone()) {
            return true;
        }
        if (looking()) {
            return false;
        }
        start(path, source, evaluate(scope, path, () -> NewRun.of(backend, workflow,
            Objects.requireNonNullElseGet(options.businessKey(), () -> pathInRun(path)), options.startOptions(), childInput, row,
            options.onParentCancel() == OnParentCancel.PROPAGATE)));
        observe(path, StepOutcome.SUCCEEDED, 0);
        progressed();
        return true;
    }

    private synchronized void start(String path, String source, NewRun child) {
        children.add(child);
        messages.addAll(child.firstMessages(null));
        row.journal().add(new Entry(path, EventKind.CHILD_START, StepStatus.OK, child.createdAt(), 0, source,
            Stored.text(Journal.shortId(child.id())), null));
    }

    /** The result of the child that the step at {@code path} has started, or null if it has none yet. */
    @Nullable Supplier<@Nullable Object> join(String path, TypeRef<?> type) {
        Entry start = Objects.requireNonNull(row.journal().get(path));
        Entry result = row.journal().get(Journal.childPath(start.text()));
        if (result == null && FOREIGN.equals(start.ref())) {
            result = lookUp(path, start.text());
        }
        if (result == null) {
            return null;
        }
        if (result.status() != StepStatus.OK) {
            throw new StepFailedException(path, result.path(),
                new WorkflowError(WorkflowFailedException.class.getName(), result.text(), null));
        }
        return recorded(result, type);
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
}
