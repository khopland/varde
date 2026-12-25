package io.github.khopland.varde.workflow;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.workflow.Workflow.Context;
import io.github.khopland.varde.workflow.Workflow.Run;
import io.github.khopland.varde.workflow.Workflow.RunStep;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiPredicate;
import org.jspecify.annotations.Nullable;

/** A named node of a compiled workflow. The builder fills in the options after it has added the node. */
final class Node<I> {

    /** What a node does. */
    sealed interface Body<I> {}

    /** The code of a step. A batch step returns a map from run id to result. */
    @FunctionalInterface
    interface Code<I> {
        @Nullable Object run(@Nullable Connection conn, List<Run<I>> runs, Context ctx) throws Exception;
    }

    /**
     * Runs code and records its result. {@code batch} code runs for all runs that are at the step, {@code sql} code in the
     * transaction that records it; {@code pure} code may run again, so the steps before it need not be saved first.
     */
    record Call<I>(Code<I> code, boolean batch, boolean sql, boolean pure) implements Body<I> {}

    /** Waits for one of some signals, or until a deadline. */
    record Await<I>(List<Expected<I>> signals, @Nullable RunStep<I, Instant> deadline) implements Body<I> {

        /** Waits for the first of these. */
        static <I> Await<I> any(Wait... waits) {
            Checks.that(waits.length > 0, "awaitAny requires at least one Wait");
            List<Expected<I>> signals = new ArrayList<>();
            List<Wait.Timer> timers = new ArrayList<>();
            for (Wait wait : waits) {
                switch (wait) {
                    case Wait.Signal<?> signal -> signals.add(new Expected<>(signal.signalName(), signal.signalType(),
                        (_, payload) -> signal.accepts(payload)));
                    case Wait.Timer timer -> timers.add(timer);
                }
            }
            return new Await<>(signals, timers.isEmpty() ? null : (run, _) -> timers.stream()
                .map(timer -> timer.end().apply(run.now())).min(Instant::compareTo).orElseThrow());
        }
    }

    record Expected<I>(String signal, Class<?> type, BiPredicate<Run<I>, @Nullable Object> filter) {}

    record Child<I>(WorkflowDescriptor<?, ?> workflow, RunStep<I, ?> input, ChildOptions options, boolean awaited)
        implements Body<I> {}

    /** Waits for the child that the step {@code start} started. */
    record AwaitChild<I>(String start) implements Body<I> {}

    /** Runs the first branch if the condition holds, and the second if not. */
    record When<I>(RunStep<I, Boolean> condition) implements Body<I> {}

    /**
     * Runs the first branch in runs that get here with the code that has it, and the second in runs that had already gone
     * past. The steps of both have the paths they would have without it, so that it can go once no run needs the second.
     */
    record Patch<I>() implements Body<I> {}

    /** Runs every branch, or the only branch once for each item. The first branch to complete ends a race. */
    record Fork<I>(@Nullable Items<I> items, boolean race) implements Body<I> {}

    record Items<I>(RunStep<I, ? extends List<?>> items, Workflow.Key<?> item, Workflow.@Nullable Key<?> results) {}

    record Undo<I>(String name, Workflow.RunAction<I> action) {}

    /** The step of a {@code mapParallel}, whose result only {@link Fork} reads. */
    static final String MAPPER = "map";

    final String name;
    final String kind;
    Body<I> body;
    final Workflow.@Nullable Key<?> output;
    final List<List<Node<I>>> branches;
    /** Its place in the whole workflow. */
    int order;
    int concurrency;
    @Nullable RetryPolicy retry;
    @Nullable Duration timeout;
    Workflow.@Nullable RunErrorHandler<I> errorHandler;
    @Nullable RunStep<I, WorkflowDecision> onTimeout;
    @Nullable Undo<I> undo;
    /** For a call of a {@link Flow}: the name of what it records, see {@link Journal.Entry#source}. */
    @Nullable String source;

    Node(String name, String kind, Body<I> body, Workflow.@Nullable Key<?> output, List<List<Node<I>>> branches) {
        this.name = checkedName(name);
        this.kind = kind;
        this.body = body;
        this.output = output;
        this.branches = branches;
    }

    static String checkedName(String name) {
        Checks.notBlank(name, "step name");
        Checks.that(name.chars().noneMatch(c -> c == '/' || c == '[' || c == ']' || c == Journal.VALUE),
            "Step name '" + name + "' must not contain '/', '[', ']' or a line break");
        return name;
    }

    /** What the journal says that a step did. */
    EventKind event() {
        return switch (kind) {
            case "PUSH" -> EventKind.PUSH;
            case "PUBLISH", "CLEAR_STATE" -> EventKind.STATE;
            case "TRANSACT", "TRANSACT_BATCH" -> EventKind.TRANSACT;
            case "AWAIT_SIGNAL" -> EventKind.SIGNAL;
            case "AWAIT_ANY" -> EventKind.WAIT_ANY;
            case "SLEEP" -> EventKind.TIMER;
            default -> EventKind.STEP;
        };
    }

    boolean isBatch() {
        return body instanceof Call<I> call && call.batch();
    }

    /** What comes before the names of the nodes in a branch. */
    String branchPrefix(String path, int branch) {
        return switch (body) {
            case When<I> _ -> path + (branch == 0 ? "/then/" : "/else/");
            case Patch<I> _ -> path.substring(0, path.length() - name.length());
            case Fork<I>(Items<I> items, _) when items != null -> path + "[" + branch + "]/";
            default -> path + "/" + branch + "/";
        };
    }

    /** Numbers the nodes, checks their names, and describes them. */
    static <I> List<StepDescriptor> describe(List<Node<I>> nodes, String prefix, int[] count) {
        return describe(nodes, prefix, count, new HashSet<>());
    }

    /** {@code names} are those that the nodes have beside them: the branches of a patch share the names of their level. */
    private static <I> List<StepDescriptor> describe(List<Node<I>> nodes, String prefix, int[] count, Set<String> names) {
        List<StepDescriptor> out = new ArrayList<>();
        for (Node<I> node : nodes) {
            String path = prefix + node.name;
            Checks.that(names.add(node.name), "Duplicate workflow step path: '" + path + "'");
            node.order = count[0]++;
            List<StepDescriptor> children = new ArrayList<>();
            Set<String> inBranches = new HashSet<>();
            for (int i = 0; i < node.branches.size(); i++) {
                if (node.body instanceof Patch<I>) { // a run takes one branch, so both may have a step of the same name
                    Set<String> own = new HashSet<>(names);
                    children.addAll(describe(node.branches.get(i), prefix, count, own));
                    inBranches.addAll(own);
                    continue;
                }
                String branch = node.body instanceof Fork<I> f && f.items() != null ? path + "[*]/" : node.branchPrefix(path, i);
                children.addAll(describe(node.branches.get(i), branch, count, new HashSet<>()));
            }
            names.addAll(inBranches);
            out.add(new StepDescriptor(path, node.name, node.kind, node.isBatch(),
                node.undo == null ? null : node.undo.name(), children));
        }
        return out;
    }
}
