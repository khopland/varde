package io.github.khopland.varde.junit;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;

/**
 * Runs the same work again and again, and each time lets the node die at another place: before and after each JDBC statement
 * and commit of the handler and its commit hooks, around {@code saveCursor}, {@code once} and {@code complete}, at what {@link CrashPoints}
 * marks, and before the commit of the task. Varde then runs the task again, and the test checks what came of it.
 *
 * <p>Get one from {@link VardeTester#crashTest()}; {@link VardeTester#assertSurvivesEveryCrash} is the short form.
 */
public final class CrashTest {

    /** The most points that a test tries unless it says otherwise. */
    public static final int DEFAULT_MAX_POINTS = 50;
    private static final int MOST_SHOWN = 10;

    /** A part of a test. {@code run} is another number each time, to make data of its own for each run. */
    @FunctionalInterface
    public interface Step {
        void run(int run) throws Throwable;
    }

    /** What to do once for each point. The checks are apart so that a failure can say which of the two failed. */
    private record Trial(Predicate<Task<?>> target, Executable work, Executable check) {}

    private record Failure(CrashReport.@Nullable Point crash, Throwable cause) {}

    private final VardeTester tester;
    private int maxPoints = DEFAULT_MAX_POINTS;
    private int only;
    private Duration timeout = Duration.ofSeconds(30);

    CrashTest(VardeTester tester) {
        this.tester = tester;
    }

    /**
     * Tries at most this many points, 50 unless set. If there are more, those that are tried are spread evenly from the
     * first to the last, and {@link CrashReport#skipped()} has the others.
     */
    public CrashTest maxPoints(int most) {
        if (most < 1) {
            throw new IllegalArgumentException("maxPoints must be >= 1");
        }
        maxPoints = most;
        return this;
    }

    /** Tries only the point with this number, which a failure has named. */
    public CrashTest only(int point) {
        if (point < 1) {
            throw new IllegalArgumentException("Points are numbered from 1");
        }
        only = point;
        return this;
    }

    /** How long each run may take, 30 seconds unless set. */
    public CrashTest timeout(Duration most) {
        timeout = Objects.requireNonNull(most, "most");
        return this;
    }

    /**
     * Pushes one task for each point and crashes it there. Each must end as the first one did, which does not crash, and
     * pass {@code check}. The draft must have another identifier for each run.
     *
     * @throws AssertionError if a task does not survive a crash. It names the points
     */
    public <T> CrashReport assertTask(IntFunction<TaskDraft<T>> draft, Step check) {
        Objects.requireNonNull(draft, "draft");
        Objects.requireNonNull(check, "check");
        Set<String> identifiers = new HashSet<>();
        List<String> expected = new ArrayList<>();
        return explore("The task", run -> {
            TaskDraft<T> task = Objects.requireNonNull(draft.apply(run), "draft");
            String topic = task.topicName();
            if (!identifiers.add(topic + "/" + task.identifier())) {
                throw new IllegalArgumentException("Task '" + task.identifier() + "' has been pushed for another run. "
                    + "Make the identifier from the number of the run, such as \"order-\" + run");
            }
            Predicate<Task<?>> isTask = t -> t.topic().equals(topic) && t.identifier().equals(task.identifier());
            return new Trial(isTask, () -> {
                PushResult pushed = tester.primaryEngine().push(task);
                if (pushed.status() != PushResult.Status.ENQUEUED) {
                    throw new AssertionError("Task '" + task.identifier() + "' on '" + topic + "' was " + pushed.status()
                        + " with a task that was there already; push a new identifier");
                }
                tester.drain(topic, timeout);
                String end = end(topic, task.identifier());
                if (expected.isEmpty()) {
                    if (end.startsWith("dead_letter")) {
                        throw new AssertionError("It is " + end);
                    }
                    expected.add(end);
                } else if (!end.equals(expected.getFirst())) {
                    throw new AssertionError("It is " + end + ", but without a crash it is " + expected.getFirst());
                }
            }, () -> check.run(run));
        });
    }

    private String end(String topic, String identifier) {
        VardeAdmin.TaskSummary task = tester.findTask(topic, identifier).orElse(null);
        return task == null ? "gone, as the topic keeps no outcomes"
            : task.state().equals("succeeded") || task.lastError() == null ? task.state() : task.state() + ": " + task.lastError();
    }

    /**
     * Does {@code scenario} once for each point, and crashes one of the tasks that run in it, whichever topic it is on. The
     * scenario pushes tasks and drains the topics; if it throws, that counts as a failure too.
     *
     * @throws AssertionError if a scenario or a check fails. It names the points
     */
    public CrashReport assertScenario(Step scenario, Step check) {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(check, "check");
        return explore("The scenario", run -> new Trial(_ -> true, () -> scenario.run(run), () -> check.run(run)));
    }

    private CrashReport explore(String subject, IntFunction<Trial> trials) {
        Trial first = trials.apply(tester.nextRun());
        CrashProbe baseline = new CrashProbe(first.target(), 0);
        Throwable broken = attempt(first, baseline);
        if (broken != null) {
            throw new AssertionError(subject + " fails without any crash: " + broken.getMessage(), broken);
        }
        List<CrashReport.Point> points = baseline.points();
        if (points.isEmpty()) {
            throw new AssertionError(subject + " has run no task, so there is nothing to crash");
        }
        if (only > points.size()) {
            throw new AssertionError(subject + " has only " + points.size() + " points, so there is no point " + only);
        }
        List<Integer> tested = new ArrayList<>();
        List<Failure> failures = new ArrayList<>();
        for (int number : only > 0 ? List.of(only) : spread(points.size(), maxPoints)) {
            Trial trial = trials.apply(tester.nextRun());
            CrashProbe probe = new CrashProbe(trial.target(), number);
            Throwable failure = attempt(trial, probe);
            CrashReport.Point crash = probe.crash();
            if (crash != null) {
                tested.add(number);
            }
            if (failure != null) {
                failures.add(new Failure(crash, failure));
            }
        }
        if (!failures.isEmpty()) {
            throw failed(subject, tested.size(), points.size(), failures);
        }
        return new CrashReport(points, tested);
    }

    private @Nullable Throwable attempt(Trial trial, CrashProbe probe) {
        try {
            tester.probed(_ -> probe, trial.work());
            trial.check().execute();
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    static List<Integer> spread(int count, int most) {
        return count <= most ? IntStream.rangeClosed(1, count).boxed().toList()
            : IntStream.range(0, most).map(i -> most == 1 ? 1 : 1 + (int) ((long) i * (count - 1) / (most - 1))).boxed().toList();
    }

    private static AssertionError failed(String subject, int tested, int count, List<Failure> failures) {
        StringBuilder text = new StringBuilder(subject).append(" does not survive ").append(failures.size()).append(" of ")
            .append(tested).append(" crashes (").append(count).append(" points):");
        failures.stream().limit(MOST_SHOWN).forEach(failure -> text.append("\n\n  ")
            .append(failure.crash() == null ? "without a crash, since this run did not get to the point" : failure.crash()).append("\n    ")
            .append(String.valueOf(failure.cause().getMessage()).strip().replace("\n", "\n    ")));
        if (failures.size() > MOST_SHOWN) {
            text.append("\n\n  … and ").append(failures.size() - MOST_SHOWN).append(" more");
        }
        failures.stream().map(Failure::crash).filter(Objects::nonNull).findFirst().ifPresent(crash ->
            text.append("\n\nTo repeat one of them alone, use crashTest().only(").append(crash.number()).append(")"));
        AssertionError error = new AssertionError(text.toString(), failures.getFirst().cause());
        failures.stream().skip(1).limit(MOST_SHOWN - 1L).forEach(failure -> error.addSuppressed(failure.cause()));
        return error;
    }
}
