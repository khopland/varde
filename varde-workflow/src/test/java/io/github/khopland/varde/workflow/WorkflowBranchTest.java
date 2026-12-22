package io.github.khopland.varde.workflow;

import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/** Loops, races and generations. */
final class WorkflowBranchTest {

    record Go(String value) {}

    interface Looping extends WorkflowSpec<Integer, String> {}

    interface Mapping extends WorkflowSpec<Integer, List<String>> {}

    interface Storing extends WorkflowSpec<Integer, List<String>> {}

    interface Racing extends WorkflowSpec<String, String> {}

    interface Counting extends WorkflowSpec<Integer, String> {}

    interface Doubling extends WorkflowSpec<Integer, Integer> {}

    interface Nesting extends WorkflowSpec<String, String> {}

    private static final Workflow.Key<String> ITEM = Workflow.Key.of("item", String.class);
    private static final Workflow.Key<String> OUT = Workflow.Key.of("out", String.class);
    private static final Workflow.Key<List<String>> ALL = Workflow.Key.of("all", new TypeRef<List<String>>() {});

    private final List<String> log = new CopyOnWriteArrayList<>();
    private final AtomicInteger atOnce = new AtomicInteger();
    private final AtomicInteger most = new AtomicInteger();
    private final Set<Integer> doubled = ConcurrentHashMap.newKeySet();

    private static List<String> items(int count) {
        return IntStream.range(0, count).mapToObj(i -> "i" + i).toList();
    }

    /** 3 kB that do not compress well. */
    private static String large(String seed) {
        return new Random(seed.hashCode()).ints(3_000, ' ', '~').mapToObj(Character::toString).collect(joining());
    }

    private final VardeWorkflows workflows = VardeWorkflows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handlers(
            Workflow.forSpec(Looping.class)
                // Every iteration has its own value in the same slot, before and after it has waited
                .forEachParallel("loop", (run, _) -> items(run.input()), ITEM, b -> b
                    .step("first", OUT, (run, ctx) -> "first:" + ctx.require(run, ITEM))
                    .sleep("nap", Duration.ofMinutes(1))
                    .doStep("second", (run, ctx) -> log.add(ctx.require(run, ITEM) + "=" + ctx.require(run, OUT))))
                .returns((run, ctx) -> String.valueOf(ctx.probe(run, OUT).isPresent())),
            Workflow.forSpec(Mapping.class)
                .mapParallel("map", (run, _) -> items(run.input()), ITEM, ALL, (run, ctx) -> {
                    most.accumulateAndGet(atOnce.incrementAndGet(), Math::max);
                    Thread.sleep(1);
                    atOnce.decrementAndGet();
                    String item = ctx.require(run, ITEM);
                    log.add(item);
                    if (item.equals("i7") && log.stream().filter(item::equals).count() == 1) {
                        throw new IllegalStateException("once");
                    }
                    return item + "!";
                }).concurrency(3)
                .sleep("nap", Duration.ofMinutes(1))
                .returns(ALL),
            Workflow.forSpec(Storing.class)
                .mapParallel("map", (run, _) -> items(run.input()), ITEM, ALL, (run, ctx) -> large(ctx.require(run, ITEM)))
                .concurrency(1)
                .sleep("nap", Duration.ofMinutes(1))
                .returns(ALL),
            Workflow.forSpec(Racing.class)
                .race("first",
                    b -> b.doStep("book", (_, _) -> log.add("book")).compensate("unbook", (_, _) -> log.add("unbook"))
                        .await("go", Go.class).step("told", String.class, (run, ctx) -> ctx.require(run, Go.class).value()),
                    b -> b.sleep("wait", Duration.ofHours(1)).step("late", String.class, (_, _) -> "late"))
                .doStep("after", (run, _) -> {
                    if (run.input().equals("fails")) {
                        throw new IllegalStateException("after");
                    }
                })
                .returns(String.class),
            Workflow.forSpec(Counting.class)
                .child("double", Doubling.class, (run, _) -> run.input())
                .with("next", (run, ctx) -> run.input() < 5 ? WorkflowDecision.continueAsNew(run.input() + 1)
                    : WorkflowDecision.complete("last " + ctx.require(run, Integer.class)))
                .build(),
            Workflow.forSpec(Doubling.class)
                .step("twice", Integer.class, (run, _) -> {
                    doubled.add(run.input());
                    return run.input() * 2;
                })
                .returns(Integer.class),
            Workflow.forSpec(Nesting.class)
                .parallel("outer",
                    a -> a.when("cond", (run, _) -> run.input().equals("yes"),
                        t -> t.forEachParallel("inner", (_, _) -> items(3), ITEM,
                            b -> b.stepBatch("batched", OUT, (runs, ctx) -> {
                                log.add("batch of " + runs.size());
                                return java.util.Map.of(runs.getFirst().id(), "x");
                            })),
                        e -> e.doStep("no", (_, _) -> log.add("no"))),
                    b -> b.await("go", Go.class))
                .returns((run, ctx) -> ctx.require(run, Go.class).value()))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(workflows));

    private WorkflowTester tester() {
        return WorkflowTester.of(workflows, ext.tester());
    }

    @Test
    void eachIterationKeepsItsOwnValuesAlsoAfterItHasWaited() {
        RunHandle<String> run = workflows.start(Looping.class, "k", 20);
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("false"));
        assertThat(log).containsExactlyInAnyOrderElementsOf(items(20).stream().map(i -> i + "=first:" + i).toList());
    }

    @Test
    void aMapRepeatsOnlyWhatFailedAndKeepsTheOrder() {
        RunHandle<List<String>> run = workflows.start(Mapping.class, "k", 40);
        assertThat(tester().runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        int before = log.size();
        assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(items(40).stream().map(i -> i + "!").toList()));
        assertThat(before).isLessThan(20);
        assertThat(log).hasSizeLessThanOrEqualTo(43); // i7 again, and at most two more that it interrupted
        assertThat(most.get()).isBetween(1, 3);
    }

    @Test
    void aLoopOverNothingAndOneOverManyItemsBothEnd() {
        assertThat(tester().runToEnd(workflows.start(Mapping.class, "none", 0)))
            .isEqualTo(new RunOutcome.Completed<>(List.of()));
        RunHandle<String> many = workflows.start(Looping.class, "many", 700);
        assertThat(tester().runToEnd(many)).isEqualTo(new RunOutcome.Completed<>("false"));
        assertThat(log).hasSize(700).doesNotHaveDuplicates();
        assertThat(workflows.admin().run(many.id()).orElseThrow().revision()) // it has 1,400 steps
            .as("branches that wait to save share an update").isLessThan(1_000);
    }

    @Test
    void largeResultsAreReadBack() {
        assertThat(tester().runToEnd(workflows.start(Storing.class, "k", 50)))
            .isEqualTo(new RunOutcome.Completed<>(items(50).stream().map(WorkflowBranchTest::large).toList()));
    }

    @Test
    void aRaceEndsWithItsFirstBranchAndUndoesTheOthersOnlyIfTheRunFails() {
        RunHandle<String> told = workflows.start(Racing.class, "a", "x");
        tester().driveAll();
        told.signal(new Go("now"));
        assertThat(tester().runToEnd(told)).isEqualTo(new RunOutcome.Completed<>("now"));
        assertThat(tester().runToEnd(workflows.start(Racing.class, "b", "x"))).isEqualTo(new RunOutcome.Completed<>("late"));
        assertThat(log).containsExactly("book", "book");
        assertThat(tester().runToEnd(workflows.start(Racing.class, "c", "fails"))).isInstanceOf(RunOutcome.Failed.class);
        assertThat(log).containsExactly("book", "book", "book", "unbook");
    }

    @Test
    void eachGenerationHasItsOwnChild() {
        RunHandle<String> run = workflows.start(Counting.class, "k", 1);
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("last 10"));
        assertThat(doubled).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
        assertThat(workflows.admin().run(run.id()).orElseThrow().generation()).isEqualTo(4);
        assertThat(workflows.admin().children(run.id())).hasSize(5);
    }

    @Test
    void branchesNest() {
        for (String input : List.of("yes", "no")) {
            RunHandle<String> run = workflows.start(Nesting.class, input, input);
            tester().driveAll();
            assertThat(run.status()).isEqualTo(RunStatus.WAITING);
            run.signal(new Go(input));
            assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(input));
        }
        assertThat(log).containsExactly("batch of 1", "batch of 1", "batch of 1", "no");
    }
}
