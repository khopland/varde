package io.github.khopland.varde.workflow;

import io.github.khopland.varde.junit.CrashReport;
import io.github.khopland.varde.junit.CrashTest;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.workflow.Journal.Entry;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Runs a workflow again and again, and lets something else go wrong each time. Get one from {@link WorkflowTester#scenario}.
 * It works the same for a plain method and for a workflow from the builder.
 */
@Experimental
public final class WorkflowScenario<I, O> {

    /** What a test does when a run has started. {@code run} is the number that its input was made from. */
    @FunctionalInterface
    public interface Started<O> {
        void accept(RunHandle<O> handle, int run) throws Throwable;
    }

    private final WorkflowTester workflows;
    private final Engine engine;
    private final VardeTester tester;
    private final Class<? extends WorkflowSpec<I, O>> workflow;
    private final IntFunction<? extends @Nullable I> input;
    private IntFunction<String> businessKey = run -> "scenario-" + run;
    private Started<O> started = (_, _) -> {};
    private int maxPoints = CrashTest.DEFAULT_MAX_POINTS;
    private int only;

    WorkflowScenario(WorkflowTester workflows, Engine engine, VardeTester tester, Class<? extends WorkflowSpec<I, O>> workflow,
                     IntFunction<? extends @Nullable I> input) {
        this.workflows = workflows;
        this.engine = engine;
        this.tester = tester;
        this.workflow = Objects.requireNonNull(workflow, "workflow");
        this.input = Objects.requireNonNull(input, "input");
    }

    /** The business key of each run, {@code scenario-<run>} unless set. */
    public WorkflowScenario<I, O> businessKey(IntFunction<String> key) {
        businessKey = Objects.requireNonNull(key, "key");
        return this;
    }

    /** Does something with each run before it executes: send it the signals that it is going to wait for. */
    public WorkflowScenario<I, O> whenStarted(Started<O> action) {
        started = Objects.requireNonNull(action, "action");
        return this;
    }

    /** Tries at most this many crashes or failing steps, 50 unless set, spread evenly if there are more. */
    public WorkflowScenario<I, O> maxPoints(int most) {
        Checks.that(most >= 1, "maxPoints must be >= 1");
        maxPoints = most;
        return this;
    }

    /** Tries only the crash or failing step with this number, which a failure has named. */
    public WorkflowScenario<I, O> only(int point) {
        Checks.that(point >= 1, "Points are numbered from 1");
        only = point;
        return this;
    }

    private RunHandle<O> start(int run) throws Throwable {
        RunHandle<O> handle = workflows.start(workflow, businessKey.apply(run), input.apply(run));
        Checks.that(handle.created(), "There is a run with the business key '" + handle.businessKey()
            + "' already. Make the key from the number of the run");
        started.accept(handle, run);
        return handle;
    }

    /**
     * Lets the node die at each place that a {@link CrashTest} knows, and before and after each step and compensation, one
     * run for each place. The run must end with the same status as without a crash, and pass {@code check}.
     */
    public CrashReport assertSurvivesEveryCrash(CrashTest.Step check) {
        List<RunStatus> expected = new ArrayList<>();
        CrashTest test = tester.crashTest().maxPoints(maxPoints);
        if (only > 0) {
            test.only(only);
        }
        return test.assertScenario(run -> {
            RunHandle<O> handle = start(run);
            RunOutcome<O> outcome = workflows.runToEnd(handle);
            RunStatus status = handle.status();
            if (expected.isEmpty()) {
                expected.add(status);
            } else if (status != expected.getFirst()) {
                throw new AssertionError(handle + " ended as " + outcome + ", but without a crash it is " + expected.getFirst());
            }
        }, check);
    }

    /**
     * Lets each step fail for good, one run for each step, those of child workflows too. Whatever had completed before it must
     * be undone, the last step first, no compensation may throw, and the run must pass {@code check}: that nothing is left
     * of it. A run that handles the failure and completes is not checked.
     *
     * <p>The step fails before its code runs. Steps that have no compensation are listed in the report.
     *
     * @throws AssertionError if a run is not undone. It names the step that failed
     */
    public CompensationReport assertCompensates(CrashTest.Step check) {
        Objects.requireNonNull(check, "check");
        StepWatch whole = new StepWatch(null);
        try {
            RunStatus status = run(whole, tester.nextRun());
            if (status != RunStatus.COMPLETED) {
                throw new AssertionError("It is " + status);
            }
        } catch (Throwable t) {
            throw new AssertionError("The workflow does not complete without a failing step: " + t.getMessage(), t);
        }
        List<StepWatch.Place> places = whole.places();
        if (only > places.size()) {
            throw new AssertionError("The workflow has only " + places.size() + " steps, so there is no step " + only);
        }
        List<CompensationReport.Failure> failures = new ArrayList<>();
        for (int number : numbers(places.size())) {
            StepWatch.Place place = places.get(number - 1);
            try {
                CompensationReport.Failure failure = fail(number, place, check);
                if (failure != null) {
                    failures.add(failure);
                }
            } catch (Throwable t) {
                throw new AssertionError("The workflow is not undone when step " + place + " fails: " + t.getMessage()
                    + "\nTo repeat this alone, use only(" + number + ")", t);
            }
        }
        CompensationReport report = new CompensationReport(failures);
        if (only == 0 && failures.stream().allMatch(failure -> failure.undone().isEmpty())) {
            throw new AssertionError("No failure has made the workflow undo anything, so there is nothing to test:\n" + report);
        }
        return report;
    }

    private List<Integer> numbers(int count) {
        return only > 0 ? List.of(only) : IntStream.rangeClosed(1, count)
            .filter(i -> count <= maxPoints || i == 1 || (long) (i - 1) * maxPoints / count != (long) (i - 2) * maxPoints / count)
            .boxed().toList();
    }

    private RunStatus run(StepWatch watch, int run) throws Throwable {
        if (!engine.watch.compareAndSet(null, watch)) {
            throw new IllegalStateException("assertCompensates is at work already");
        }
        try {
            RunHandle<O> handle = start(run);
            workflows.runToEnd(handle);
            workflows.driveAll(); // children that were told to stop
            return handle.status();
        } finally {
            engine.watch.set(null);
        }
    }

    /** Returns null if this run did not come to the step. */
    private CompensationReport.@Nullable Failure fail(int number, StepWatch.Place place, CrashTest.Step check) throws Throwable {
        StepWatch watch = new StepWatch(place);
        int run = tester.nextRun();
        RunStatus status = run(watch, run);
        if (!watch.hasFailed()) {
            return null;
        }
        List<String> undone = new ArrayList<>();
        List<String> kept = new ArrayList<>();
        for (RunRow row : engine.store.load(watch.runs())) {
            if (row.status == RunStatus.COMPENSATION_FAILED || row.status == RunStatus.STUCK) {
                throw new AssertionError("Run '" + row.key + "' of workflow '" + row.workflow + "' is " + row.status + ": " + row.error);
            }
            if (row.status != RunStatus.COMPLETED) {
                undone(row, undone, kept);
            }
        }
        if (status != RunStatus.COMPLETED) {
            check.run(run);
        }
        return new CompensationReport.Failure(number, place.toString(), status == RunStatus.COMPLETED, undone, kept);
    }

    /** Checks the order in which a run was undone. */
    private static void undone(RunRow row, List<String> undone, List<String> kept) {
        List<Entry> entries = row.journal().entries();
        List<String> here = entries.stream().filter(entry -> entry.kind() == EventKind.COMPENSATION)
            .map(entry -> entry.path().substring(Journal.UNDONE.length())).toList();
        int last = Integer.MAX_VALUE;
        for (String path : here) {
            int done = IntStream.range(0, entries.size()).filter(i -> isDone(entries, entries.get(i), path)).findFirst().orElse(-1);
            if (done >= last) {
                throw new AssertionError("Step '" + path + "' was undone after steps that had completed before it: " + here);
            }
            last = done;
        }
        undone.addAll(here);
        entries.stream().filter(entry -> (entry.kind() == EventKind.STEP || entry.kind() == EventKind.TRANSACT)
                && entry.status() == StepStatus.OK && entry.path().indexOf(Journal.VALUE) < 0 && !here.contains(entry.path()))
            .map(Entry::path).forEach(kept::add);
    }

    /** Whether the step at {@code path} was done with this entry. For a child, that is the one with its result. */
    private static boolean isDone(List<Entry> entries, Entry entry, String path) {
        if (entry.kind() == EventKind.CHILD_DONE) {
            return entries.stream().anyMatch(start -> start.kind() == EventKind.CHILD_START
                && (start.path().equals(path) || start.path().equals(path + "/start"))
                && entry.path().equals(Journal.childPath(start.text())));
        }
        return entry.kind() != EventKind.CHILD_START && entry.path().equals(path);
    }
}
