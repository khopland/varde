package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.workflow.Activation.Halt;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Node.Await;
import io.github.khopland.varde.workflow.Node.Body;
import io.github.khopland.varde.workflow.Node.Call;
import io.github.khopland.varde.workflow.Node.Child;
import io.github.khopland.varde.workflow.Node.Expected;
import io.github.khopland.varde.workflow.Values.Stored;
import java.lang.StackWalker.StackFrame;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Follows a method, or one of its branches, through what the run has recorded and on from there. Each call of the method
 * must be the one that the run recorded at the same place; what the journal has beyond them, the method must get to.
 */
final class Strand<I> implements Flow {

    /** How a method or branch ended. */
    sealed interface Outcome<T extends @Nullable Object> {}

    record Done<T extends @Nullable Object>(T value) implements Outcome<T> {}

    record Thrown<T extends @Nullable Object>(Throwable cause) implements Outcome<T> {}

    /** It waits, or the whole activation ends. */
    record Halted<T extends @Nullable Object>(Halt halt) implements Outcome<T> {}

    @FunctionalInterface
    private interface Op<R extends @Nullable Object> {
        R run(String path, String source);
    }

    private static final TypeRef<Object> UNTYPED = TypeRef.of(Object.class);
    private static final StackWalker STACK = StackWalker.getInstance();

    private final Activation<I, ?> activation;
    /** What comes before the names of its steps. */
    private final String prefix;
    private final Scope scope;
    /** What the run had recorded here when the activation began, in the order of the calls. */
    private final List<Entry> recorded;
    private int next;
    private final Map<String, Integer> names = new HashMap<>();
    private final List<BranchFork<?>> forks = new ArrayList<>();
    private @Nullable Thread owner;
    /** Whether a call is under way, in which the method has nothing to say. */
    private boolean busy;
    /** Why the method must end, whatever it does with the exception that says so. */
    private @Nullable Halt halt;
    private Instant now;
    /** The last call: its path, its line, and what it was. */
    private @Nullable String path;
    private @Nullable String source;
    private @Nullable EventKind kind;

    Strand(Activation<I, ?> activation, String prefix, Scope scope, Instant start) {
        this.activation = activation;
        this.prefix = prefix;
        this.scope = scope;
        this.recorded = activation.recordedIn(prefix);
        this.now = start;
    }

    /** Runs the method until it ends or must wait, and then waits for its branches to do the same. */
    <T extends @Nullable Object> Outcome<T> follow(Branch<T> code) {
        owner = Thread.currentThread();
        Outcome<T> outcome;
        try {
            outcome = new Done<>(activation.method(scope, () -> code.run(this)));
        } catch (Throwable t) {
            outcome = new Thrown<>(t);
        }
        owner = null;
        List<Outcome<?>> others = new ArrayList<>();
        forks.forEach(fork -> others.add(fork.outcome.join()));
        if (halt == null) {
            halt = activation.ended(scope); // then it says nothing how the method did
        }
        if (halt == null && outcome instanceof Thrown<T>(CheckpointException e)) {
            halt = activation.stuck(scope, e);
        }
        if (halt == null && !(outcome instanceof Thrown<T>(Error _)) && !skipPatches()) {
            halt = activation.stuck(scope, changed(recorded.get(next), outcome instanceof Thrown<T>(Throwable t)
                ? "now throws " + t + at(t) : "now ends without it", null));
        }
        for (int i = 0; i < others.size() && halt == null; i++) {
            if (!forks.get(i).joined && others.get(i) instanceof Halted<?>(Halt other)) {
                halt = other;
            } else if (!forks.get(i).joined && others.get(i) instanceof Thrown<?>(Throwable t) && outcome instanceof Done<T>) {
                outcome = new Thrown<>(t);
            }
        }
        Halt end = halt;
        return end == null ? outcome : new Halted<>(end);
    }

    // ---- following what is recorded ----

    /** Checks that the method may make a call now. */
    private void enter() {
        if (!Thread.currentThread().equals(owner)) {
            throw new CheckpointException(Diagnostic.error("VRD-E604", "Flow called from the wrong thread")
                .location(Diagnostic.Location.Kind.SOURCE, line(), workflowContext())
                .note("A Flow only works on the thread of the workflow method or fork branch that received it.")
                .fix("Use flow.fork(name, branch -> ...) for concurrent steps and call methods on the branch's Flow",
                    "flow.fork(\"parallel\", branch -> branch.step(\"work\", () -> ...));", "java")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        if (busy) {
            throw new CheckpointException(Diagnostic.error("VRD-E604", "Flow cannot be called from inside a step")
                .location(Diagnostic.Location.Kind.SOURCE, line(), workflowContext())
                .note("Steps execute user work and must not call Flow methods nested inside them.")
                .fix("Move the Flow call outside the step body so it runs directly in the workflow method")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        Halt end = halt;
        if (end != null) {
            throw end;
        }
        end = activation.ended(scope);
        if (end != null) {
            halt = end;
            throw end;
        }
    }

    /** Does something in which the application's code has no part, or a step that can be interrupted on its own. */
    private <R extends @Nullable Object> R inside(Supplier<R> op) {
        Thread thread = Thread.currentThread();
        busy = true;
        scope.leave(thread);
        try {
            return op.get();
        } catch (Halt e) {
            halt = e;
            throw e;
        } catch (CheckpointException e) {
            Halt end = activation.stuck(scope, e);
            halt = end;
            throw end;
        } finally {
            scope.enter(thread);
            busy = false;
        }
    }

    /** Makes the next call of the method, which must be the next one that the run has recorded if there is one. */
    private <R extends @Nullable Object> R call(String name, EventKind what, Op<R> op) {
        enter();
        String called = numbered(name);
        String line = line();
        return inside(() -> {
            if (!skipPatches()) {
                Entry expected = recorded.get(next);
                if (!expected.path().equals(called) || !same(expected.kind(), what)) {
                    throw changed(expected, "now does " + describe(called, what), line);
                }
                next++;
            }
            path = called;
            source = line;
            kind = what;
            R result = op.run(called, Journal.SOURCE + line);
            Entry entry = activation.row.journal().get(called);
            if (entry != null) {
                passed(entry.at());
            }
            return result;
        });
    }

    private void passed(Instant time) {
        Instant at = time.truncatedTo(ChronoUnit.MILLIS); // as the journal has it when the run goes on
        now = at.isAfter(now) ? at : now;
    }

    private String numbered(String name) {
        Checks.that(Node.checkedName(name).indexOf('#') < 0, "Step name '" + name + "' must not contain '#'");
        int count = names.merge(name, 1, Integer::sum);
        return prefix + name + (count == 1 ? "" : "#" + count);
    }

    /** Passes the patches that the code no longer has. Returns true if nothing else that is recorded is left. */
    private boolean skipPatches() {
        while (next < recorded.size() && recorded.get(next).kind() == EventKind.BRANCH) {
            next++;
        }
        return next == recorded.size();
    }

    /** A step may begin or cease to have SQL. */
    private static boolean same(EventKind a, EventKind b) {
        return a == b || (isStep(a) && isStep(b));
    }

    private static boolean isStep(EventKind kind) {
        return kind == EventKind.STEP || kind == EventKind.TRANSACT;
    }

    private CodeChangedException changed(Entry expected, String instead, @Nullable String line) {
        String was = Objects.requireNonNullElse(expected.source(), "an unknown line");
        String previous = path;
        String locLabel = line != null ? line : was;
        Diagnostic.Builder b = Diagnostic.error("VRD-E601",
                "workflow replay diverged from recorded journal (run is now STUCK)")
            .location(Diagnostic.Location.Kind.SOURCE, locLabel, workflowContext());
        if (previous != null) {
            String prevDesc = "'" + previous + "' (" + source + ")";
            b.comparison("previous step", "Recorded in journal", prevDesc, "Executed by current code", prevDesc);
        }
        b.comparison("next call",
            "Recorded in journal", describe(expected.path(), expected.kind()) + " at " + was,
            "Executed by current code", instead + (line == null ? "" : " at " + line));
        return new CodeChangedException(expected.path(), b
            .note("Code between steps re-executes on every replay and must make the same calls. "
                + "Read values that can change (such as Instant.now() or UUID.randomUUID()) inside a step.")
            .fix("If steps were added or removed while runs were in flight, guard the change with flow.patched(...)",
                "if (flow.patched(\"my-change\")) {\n    // new step(s)\n}", "java")
            .fix("After deploying the fix, revive the stuck run via WorkflowAdmin.revive(runId) or the dashboard")
            .doc("docs/workflows.md#changing-a-workflow-while-runs-are-under-way")
            .build());
    }

    private String workflowContext() {
        return "workflow \"" + activation.row.workflow + "\", run " + activation.row.id
            + ", key \"" + activation.row.key + "\"";
    }

    private static String describe(String path, EventKind kind) {
        return switch (kind) {
            case STEP, TRANSACT -> "step";
            case TIMER -> "sleep";
            case SIGNAL, WAIT_ANY -> "await";
            case CHILD_START -> "child";
            case PARALLEL -> "fork";
            case PUSH -> "push";
            case STATE -> "publish";
            default -> kind.name();
        } + " '" + path + "'";
    }

    // ---- lines of code ----

    /** The line that called the flow. */
    private static String line() {
        return STACK.walk(frames -> frames.filter(frame -> !isOwn(frame.getClassName())).findFirst()
            .map(StackFrame::toStackTraceElement).map(Strand::line)).orElse("an unknown line");
    }

    private static String line(StackTraceElement frame) {
        String file = frame.getFileName();
        return file != null && frame.getLineNumber() > 0 ? file + ":" + frame.getLineNumber()
            : frame.getClassName() + "." + frame.getMethodName();
    }

    private static boolean isOwn(String className) {
        return className.equals(Strand.class.getName()) || className.startsWith(Strand.class.getName() + "$")
            || className.equals(Flow.class.getName());
    }

    /** Where the application's code threw this. */
    private static String at(Throwable t) {
        for (StackTraceElement frame : t.getStackTrace()) {
            if (!frame.getClassName().startsWith("java.") && !isOwn(frame.getClassName())) {
                return " at " + line(frame);
            }
        }
        return "";
    }

    // ---- steps ----

    @Override
    @SuppressWarnings("FunctionalInterfaceClash")
    public <T extends @Nullable Object> T step(String name, StepOptions options, Code<T> code) {
        return perform(name, options, UNTYPED, false, _ -> code.run());
    }

    @Override
    @SuppressWarnings("FunctionalInterfaceClash")
    public void step(String name, StepOptions options, Action code) {
        this.<@Nullable Object>perform(name, options, null, false, _ -> {
            code.run();
            return null;
        });
    }

    @Override
    public <T> T step(String name, StepOptions options, TypeRef<T> type, Code<T> code) {
        return perform(name, options, type, false, _ -> code.run());
    }

    @Override
    public <T extends @Nullable Object> T transact(String name, StepOptions options, TxCode<T> code) {
        return perform(name, options, UNTYPED, true, conn -> code.run(Objects.requireNonNull(conn)));
    }

    @Override
    public void transactVoid(String name, StepOptions options, TxAction code) {
        this.<@Nullable Object>perform(name, options, null, true, conn -> {
            code.run(Objects.requireNonNull(conn));
            return null;
        });
    }

    @Override
    public <T> T transact(String name, StepOptions options, TypeRef<T> type, TxCode<T> code) {
        return perform(name, options, type, true, conn -> code.run(Objects.requireNonNull(conn)));
    }

    @FunctionalInterface
    private interface StepCode<T extends @Nullable Object> {
        T run(@Nullable Connection connection) throws Exception;
    }

    /** {@code type} is null for a step that gives nothing, and {@link #UNTYPED} if the class of the result says it. */
    private <T extends @Nullable Object> T perform(
        String name, StepOptions options, @Nullable TypeRef<?> type, boolean sql, StepCode<T> code
    ) {
        Workflow.Key<?> output = type == null ? null : Workflow.Key.of(type);
        return call(name, sql ? EventKind.TRANSACT : EventKind.STEP, (at, line) -> {
            Call<I> body = new Call<>((conn, _, _) -> checked(at, type, code.run(conn)), false, sql, false);
            Node<I> node = node(name, sql ? "TRANSACT" : "STEP", body, output, line);
            node.retry = options.retry();
            node.timeout = options.timeout();
            return result(at, node, own -> activation.call(node, body, at, own));
        });
    }

    /** Refuses a result that could not be read back, before anything of the step is recorded. */
    private static @Nullable Object checked(String step, @Nullable TypeRef<?> type, @Nullable Object value) {
        if (value != null && type != null && UNTYPED.equals(type) && (value instanceof Collection<?> || value instanceof Map<?, ?>
                || value instanceof Optional<?> || value.getClass().getTypeParameters().length > 0)) {
            String simple = value instanceof List<?> ? "List<Item>"
                : value instanceof Set<?> ? "Set<Item>"
                : value instanceof Map<?, ?> ? "Map<String, Item>"
                : value instanceof Optional<?> ? "Optional<Item>"
                : value.getClass().getSimpleName() + "<...>";
            throw new CheckpointException(Diagnostic.error("VRD-E602",
                    "step '" + step + "' returned parameterized type " + value.getClass().getSimpleName() + " without a TypeRef")
                .location(Diagnostic.Location.Kind.SOURCE, line(), "step: " + step)
                .comparison("return type", "returned", value.getClass().getName(), "declared", "(erased — no TypeRef)")
                .note("Java erases generic type parameters at runtime, so Varde cannot deserialize the journaled result "
                    + "back into the right element types without a TypeRef.")
                .fix("Pass a TypeRef to flow.step(...) or flow.transact(...)",
                    "flow.step(\"" + step + "\", new TypeRef<" + simple + ">() {}, () -> ...)", "java")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        return value;
    }

    private static <I> Node<I> node(
        String name, String kind, Body<I> body, Workflow.@Nullable Key<?> output, String source
    ) {
        Node<I> node = new Node<>(name, kind, body, output, List.of());
        node.source = source;
        return node;
    }

    /** Lets the activation do a call, and returns what that gives. The method can't go on if there is nothing yet. */
    @SuppressWarnings({"unchecked", "NullAway", "TypeParameterUnusedInFormals"}) // null if the code of the step returned null
    private <T extends @Nullable Object> T result(String at, Node<I> node, Function<Scope, Boolean> call) {
        Scope own = new Scope(scope);
        if (!call.apply(own)) {
            throw activation.waiting(at);
        }
        Workflow.Key<?> output = node.output;
        if (output == null) {
            return (T) null;
        }
        Entry entry = activation.row.journal().get(at);
        Stored value = entry == null ? null : entry.value();
        if (value != null && UNTYPED.equals(output.type()) && value.type() == null && value.bytes().length > 0) {
            throw new CheckpointException(Diagnostic.error("VRD-E603",
                    "step '" + at + "' was recorded with a TypeRef and cannot be read without it")
                .location(Diagnostic.Location.Kind.SOURCE, source != null ? source : line(), workflowContext())
                .comparison("TypeRef", "recorded in journal", "TypeRef (erased class omitted)", "current call", "none")
                .fix("Pass the matching TypeRef when reading step '" + at + "'",
                    "flow.step(\"" + at + "\", new TypeRef<...>() {}, () -> ...)", "java")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        try {
            return (T) own.get(output);
        } catch (CheckpointException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new CheckpointException(Diagnostic.error("VRD-E603",
                    "cannot decode recorded output of step '" + at + "' as " + output.type().type().getTypeName())
                .location(Diagnostic.Location.Kind.SOURCE, source != null ? source : line(), workflowContext())
                .summary(e.getMessage())
                .fix("Ensure the return type of step '" + at + "' is compatible with the value recorded in the journal")
                .doc("docs/workflows.md#changing-a-workflow-while-runs-are-under-way")
                .build(), e);
        }
    }

    @Override
    public void compensate(String name, Action undo) {
        enter();
        Checks.notBlank(name, "name");
        String step = path;
        if (step == null || kind == null || !(isStep(kind) || kind == EventKind.CHILD_START)) {
            throw new CheckpointException(Diagnostic.error("VRD-E605",
                    "compensate(\"" + name + "\") must immediately follow the step or child it undoes")
                .location(Diagnostic.Location.Kind.SOURCE, line(), workflowContext())
                .fix("Call flow.compensate(\"" + name + "\", ...) right after flow.step(...) or flow.child(...)",
                    "flow.step(\"reserve\", () -> ...);\nflow.compensate(\"" + name + "\", () -> ...);", "java")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        activation.undoable(new Node.Undo<>(name, (_, _) -> undo.run()), step, scope);
        kind = null; // it has one now
    }

    @Override
    public void push(String name, TaskDraft<?> draft) {
        Objects.requireNonNull(draft, "draft");
        record(name, "PUSH", EventKind.PUSH, visit -> visit.push(draft));
    }

    @Override
    public void publish(Object state) {
        Objects.requireNonNull(state, "state");
        record("publish", "PUBLISH", EventKind.STATE, visit -> visit.publish(state.getClass(), state));
    }

    /** Records something that is done when it is recorded, so nothing need be saved before it. */
    private void record(String name, String nodeKind, EventKind event, Consumer<Visit<?>> code) {
        this.<@Nullable Object>call(name, event, (at, line) -> {
            Call<I> body = new Call<>((_, runs, _) -> {
                code.accept(Visit.of(runs.getFirst()));
                return null;
            }, false, false, true);
            Node<I> node = node(name, nodeKind, body, null, line);
            return result(at, node, own -> activation.call(node, body, at, own));
        });
    }

    // ---- waiting ----

    @Override
    public void sleep(String name, Duration duration) {
        Checks.notNegative(duration, "duration");
        sleep(name, (run, _) -> run.now().plus(duration));
    }

    @Override
    public void sleepUntil(String name, Instant time) {
        Objects.requireNonNull(time, "time");
        sleep(name, (_, _) -> time);
    }

    private void sleep(String name, Workflow.RunStep<I, Instant> end) {
        this.<@Nullable Object>await(name, "SLEEP", EventKind.TIMER, new Await<>(List.of(), end), Void.class);
    }

    @Override
    public <S> S await(String name, Class<S> signalType) {
        return await(name, "AWAIT_SIGNAL", EventKind.SIGNAL, new Await<>(List.of(signal(signalType)), null), signalType);
    }

    @Override
    public <S> S await(String name, Class<S> signalType, Duration timeout) {
        Checks.notNegative(timeout, "timeout");
        return await(name, "AWAIT_SIGNAL", EventKind.SIGNAL,
            new Await<>(List.of(signal(signalType)), (run, _) -> run.now().plus(timeout)), signalType);
    }

    private static <I> Expected<I> signal(Class<?> type) {
        return new Expected<>(SpecResolver.resolveName(type), type, (_, _) -> true);
    }

    @Override
    public WaitResult awaitAny(String name, Wait... waits) {
        return await(name, "AWAIT_ANY", EventKind.WAIT_ANY, Await.any(waits), WaitResult.class);
    }

    @SuppressWarnings("TypeParameterUnusedInFormals")
    private <T extends @Nullable Object> T await(
        String name, String nodeKind, EventKind event, Await<I> await, Class<?> type
    ) {
        return call(name, event, (at, line) -> {
            Node<I> node = node(name, nodeKind, await, event == EventKind.TIMER ? null : Workflow.Key.of(type), line);
            await.signals().forEach(expected -> activation.expect(expected.signal(), expected.type()));
            T result = result(at, node, own -> activation.await(node, await, at, own));
            Entry entry = activation.row.journal().get(at);
            if (event == EventKind.SIGNAL && entry != null && entry.status() == StepStatus.TIMED_OUT) {
                passed(entry.at());
                throw new AwaitTimeoutException(at, await.signals().getFirst().signal(), entry.deadline());
            }
            return result;
        });
    }

    // ---- beside the method ----

    private final class BranchFork<T extends @Nullable Object> implements Fork<T> {
        final CompletableFuture<Outcome<T>> outcome = new CompletableFuture<>();
        private final Strand<I> strand;
        boolean joined;

        BranchFork(Strand<I> strand) {
            this.strand = strand;
        }

        void start(Branch<T> code) {
            activation.beside(() -> outcome.complete(strand.follow(code)),
                t -> outcome.complete(new Halted<>(activation.lost(strand.scope, t))));
        }

        @Override
        public T join() {
            enter();
            Outcome<T> how = inside(outcome::join);
            joined = true;
            passed(strand.now);
            return switch (how) {
                case Done<T>(T value) -> value;
                case Halted<T>(Halt other) -> {
                    halt = other;
                    throw other;
                }
                case Thrown<T>(RuntimeException e) -> throw e;
                case Thrown<T>(Error e) -> throw e;
                case Thrown<T>(Throwable e) -> throw new CompletionException(e);
            };
        }
    }

    private record ChildFork<T extends @Nullable Object>(Supplier<T> result) implements Fork<T> {
        @Override
        public T join() {
            return result.get();
        }
    }

    @Override
    public <T extends @Nullable Object> Fork<T> fork(String name, Branch<T> branch) {
        Objects.requireNonNull(branch, "branch");
        return call(name, EventKind.PARALLEL, (at, line) -> {
            Entry entry = activation.row.journal().get(at);
            if (entry == null) {
                if (activation.looking()) {
                    throw activation.waiting(at);
                }
                entry = new Entry(at, EventKind.PARALLEL, StepStatus.OK, activation.now(), 0, line, null, null);
                activation.stage(entry);
            }
            BranchFork<T> fork = new BranchFork<>(new Strand<>(activation, at + "/", new Scope(scope),
                entry.at().truncatedTo(ChronoUnit.MILLIS)));
            forks.add(fork);
            fork.start(branch);
            return fork;
        });
    }

    @Override
    public <CI, CO> Fork<CO> startChild(
        String name, Class<? extends WorkflowSpec<CI, CO>> workflow, ChildOptions options, @Nullable CI input
    ) {
        WorkflowDescriptor<CI, CO> descriptor = WorkflowDescriptor.resolve(workflow);
        return call(name, EventKind.CHILD_START, (at, line) -> {
            Child<I> child = new Child<>(descriptor, (_, _) -> input, options, false);
            Node<I> node = node(name, "START_CHILD", child, Workflow.Key.of(descriptor.outputType()), line);
            if (!activation.child(node, child, at, scope)) {
                throw activation.waiting(at);
            }
            return new ChildFork<>(() -> {
                enter();
                return inside(() -> {
                    CO result = result(at, node, own -> activation.join(node, at, at, own));
                    passed(activation.childEnd(at));
                    return result;
                });
            });
        });
    }

    // ---- the run ----

    @Override
    public boolean patched(String changeId) {
        enter();
        String id = numbered(changeId);
        for (Entry entry : recorded) {
            if (entry.kind() == EventKind.BRANCH && entry.path().equals(id)) {
                passed(entry.at());
                return activation.patched(id, true);
            }
        }
        if (recorded.subList(next, recorded.size()).stream().anyMatch(entry -> entry.kind() != EventKind.BRANCH)) {
            return activation.patched(id, false);
        }
        if (!activation.looking()) {
            Entry entry = new Entry(id, EventKind.BRANCH, StepStatus.OK, activation.now(), 0, Journal.SOURCE + line(),
                Stored.text("0"), null);
            activation.stage(entry);
            passed(entry.at());
        }
        return activation.patched(id, true);
    }

    @Override
    public RuntimeException continueAsNew(@Nullable Object nextInput) {
        enter();
        String line = line();
        return inside(() -> {
            if (!skipPatches()) {
                throw changed(recorded.get(next), "now continues as new", line);
            }
            throw activation.looking() ? activation.waiting(prefix + "continueAsNew")
                : activation.decided(scope, WorkflowDecision.continueAsNew(nextInput));
        });
    }

    @Override
    public UUID runId() {
        return activation.row.id;
    }

    @Override
    public String businessKey() {
        return activation.row.key;
    }

    @Override
    public Map<String, String> headers() {
        return activation.row.headers;
    }

    @Override
    public int workflowVersion() {
        return activation.row.version;
    }

    @Override
    public Instant now() {
        return now;
    }
}
