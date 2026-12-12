package io.github.khopland.varde.junit;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.steps.BatchKey;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.PipelineObserver;
import io.github.khopland.varde.steps.PipelineObserver.StepRun;
import io.github.khopland.varde.steps.Steps;
import io.github.khopland.varde.steps.TaskKey;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

/** {@link Mode#concurrent(int)} and {@link PipelineObserver}, on {@link TestTask}s: no database. */
class PipelineConcurrencyAndObserverTest {

    private static final TaskKey<Integer> SIZE = TaskKey.of("size");
    private static final TaskKey<String> LABEL = TaskKey.of("label");
    private static final BatchKey<String> REGION = BatchKey.of("region");

    private static List<Task<String>> tasks(int n) {
        List<Task<String>> tasks = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            tasks.add(TestTask.of("t" + i, "payload-" + i));
        }
        return tasks;
    }

    @Test
    void concurrentCapsHowManyTasksRunAtOnce() throws Exception {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withEach(Mode.concurrent(3), (task, s) -> {
                int now = running.incrementAndGet();
                peak.accumulateAndGet(now, Math::max);
                Thread.sleep(30);
                running.decrementAndGet();
                return Decision.success();
            })
            .build();

        Pipeline.Result result = pipeline.run(tasks(12));

        assertThat(result.decisions().values()).allMatch(d -> d instanceof Decision.Success);
        assertThat(peak.get()).isEqualTo(3);
    }

    @Test
    void concurrentKeepsPerTaskFailuresAndBatchOrder() throws Exception {
        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withEach(Mode.concurrent(2), (task, s) -> {
                if (task.identifier().equals("t2")) {
                    throw new IllegalStateException("boom");
                }
                return Decision.success();
            })
            .build();
        List<Task<String>> batch = tasks(5);

        Pipeline.Result result = pipeline.run(batch);

        assertThat(result.decisions().keySet()).containsExactlyElementsOf(batch.stream().map(Task::id).toList());
        assertThat(result.decision(batch.get(2))).isInstanceOf(Decision.Retry.class);
        assertThat(result.decision(batch.get(4))).isInstanceOf(Decision.Success.class);
    }

    @Test
    void modes() {
        assertThat(Mode.concurrent(1)).isSameAs(Mode.SEQUENTIAL);
        assertThat(Mode.concurrent(4)).isEqualTo(Mode.concurrent(4)).hasToString("CONCURRENT(4)");
        assertThat(Mode.concurrent(4).maxParallel()).isEqualTo(4);
        assertThat(Mode.PARALLEL.maxParallel()).isEqualTo(Integer.MAX_VALUE);
        assertThatThrownBy(() -> Mode.concurrent(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void observerSeesEveryStepWithItsNumberNameTasksAndStops() throws Exception {
        List<StepRun> runs = new CopyOnWriteArrayList<>();
        Pipeline<String> pipeline = Pipeline.<String>builder()
            .provideBatch(REGION, _ -> "eu")
            .provideEach(SIZE, task -> task.payload().length())
            .withEach(Steps.<String>each((task, s) -> task.identifier().equals("t1")
                ? Decision.filtered("odd one out") : Decision.success()).named("drop t1"))
            .parallel(p -> p
                .provideEach(LABEL, SIZE, (task, size) -> "n" + size)
                .withBatchAction((tasks, s) -> {}))
            .observer(runs::add)
            .build();
        List<Task<String>> batch = tasks(3);

        pipeline.run(batch);

        Map<Integer, StepRun> byStep = new LinkedHashMap<>();
        for (StepRun run : runs) {
            byStep.put(run.step(), run);
        }
        assertThat(byStep).containsOnlyKeys(1, 2, 3, 4, 5);

        assertThat(byStep.get(1).name()).isEqualTo("provides region");
        assertThat(byStep.get(1).kind()).isEqualTo(PipelineObserver.Kind.BATCH);
        assertThat(byStep.get(1).mode()).isNull();

        assertThat(byStep.get(2).name()).isEqualTo("provides size");
        assertThat(byStep.get(2).mode()).isEqualTo(Mode.PARALLEL);
        assertThat(byStep.get(2).tasks()).isEqualTo(3);

        StepRun drop = byStep.get(3);
        assertThat(drop.name()).isEqualTo("drop t1");
        assertThat(drop.kind()).isEqualTo(PipelineObserver.Kind.EACH);
        assertThat(drop.stopped()).containsOnlyKeys(batch.get(1).id());
        assertThat(drop.stopped().get(batch.get(1).id())).isInstanceOf(Decision.Filtered.class);
        assertThat(drop.elapsed().isNegative()).isFalse();

        assertThat(byStep.get(4).name()).isEqualTo("provides label, requires size");
        assertThat(byStep.get(4).tasks()).isEqualTo(2);
        assertThat(byStep.get(5).name()).isEqualTo("batch step");
        assertThat(byStep.get(5).tasks()).isEqualTo(2);
    }

    @Test
    void stepsWithNothingLeftAreNotReportedAndObserverErrorsAreIgnored() throws Exception {
        List<Integer> seen = new CopyOnWriteArrayList<>();
        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withEach((task, s) -> Decision.filtered("all gone"))
            .withEach((task, s) -> Decision.success())
            .observer(run -> {
                seen.add(run.step());
                throw new IllegalStateException("observer bug");
            })
            .build();
        List<Task<String>> batch = tasks(2);

        Pipeline.Result result = pipeline.run(batch);

        assertThat(seen).containsExactly(1);
        assertThat(result.decision(batch.get(0))).isInstanceOf(Decision.Filtered.class);
    }

    @Test
    void embeddedStepsAreNumberedInTheEnclosingPipeline() throws Exception {
        Pipeline<String> inner = Pipeline.<String>builder()
            .withEach(Steps.<String>each((task, s) -> Decision.success()).named("inner"))
            .build();
        List<StepRun> runs = new CopyOnWriteArrayList<>();
        Pipeline<String> outer = Pipeline.<String>builder()
            .withEach(Steps.<String>each((task, s) -> Decision.success()).named("first"))
            .withPipeline(inner)
            .withPipeline(inner)
            .observer(runs::add)
            .build();

        outer.run(tasks(1));

        assertThat(runs).extracting(StepRun::step, StepRun::name)
            .containsExactly(
                tuple(1, "first"),
                tuple(2, "inner"),
                tuple(3, "inner"));
    }

    @Test
    void namesSurviveLaterKeyDeclarations() throws Exception {
        List<String> names = new CopyOnWriteArrayList<>();
        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withEach(Steps.<String>each((task, s) -> {
                s.put(SIZE, 1);
                return Decision.success();
            }).named("sizer").provides(SIZE))
            .observer(run -> names.add(run.name()))
            .build();

        pipeline.run(tasks(1));

        assertThat(names).containsExactly("sizer");
    }
}
