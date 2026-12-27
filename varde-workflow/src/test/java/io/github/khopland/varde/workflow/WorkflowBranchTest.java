package io.github.khopland.varde.workflow;

import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.RetryPolicy;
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

/** Loops over many items, and generations. */
final class WorkflowBranchTest {

    interface Looping extends WorkflowSpec<Integer, String> {}

    interface Mapping extends WorkflowSpec<Integer, List<String>> {}

    interface Storing extends WorkflowSpec<Integer, List<String>> {}

    interface Counting extends WorkflowSpec<Integer, String> {}

    interface Doubling extends WorkflowSpec<Integer, Integer> {}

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
                .method((count, flow) -> {
                    flow.forEachParallel("loop", items(count), (branch, item) -> {
                        String first = branch.step("first", () -> "first:" + item);
                        branch.sleep("nap", Duration.ofMinutes(1));
                        branch.step("second", () -> log.add(item + "=" + first));
                    });
                    return "done";
                }),
            Workflow.forSpec(Mapping.class)
                .method((count, flow) -> {
                    List<String> all = flow.mapParallel("map", items(count), 3, (branch, item) -> branch.step("work", () -> {
                        most.accumulateAndGet(atOnce.incrementAndGet(), Math::max);
                        Thread.sleep(1);
                        atOnce.decrementAndGet();
                        log.add(item);
                        if (item.equals("i7") && log.stream().filter(item::equals).count() == 1) {
                            throw new IllegalStateException("once");
                        }
                        return item + "!";
                    }));
                    flow.sleep("nap", Duration.ofMinutes(1));
                    return all;
                }),
            Workflow.forSpec(Storing.class)
                .method((count, flow) -> {
                    List<String> all = flow.mapParallel("map", items(count), 1, (branch, item) ->
                        branch.step("work", () -> large(item)));
                    flow.sleep("nap", Duration.ofMinutes(1));
                    return all;
                }),
            Workflow.forSpec(Counting.class)
                .method((count, flow) -> {
                    int doubled = flow.child("double", Doubling.class, count);
                    if (count < 5) {
                        throw flow.continueAsNew(count + 1);
                    }
                    return "last " + doubled;
                }),
            Workflow.forSpec(Doubling.class)
                .method((count, flow) -> flow.step("twice", () -> {
                    doubled.add(count);
                    return count * 2;
                })))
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
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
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
        assertThat(tester().runToEnd(many)).isEqualTo(new RunOutcome.Completed<>("done"));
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
    void eachGenerationHasItsOwnChild() {
        RunHandle<String> run = workflows.start(Counting.class, "k", 1);
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("last 10"));
        assertThat(doubled).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
        assertThat(workflows.admin().run(run.id()).orElseThrow().generation()).isEqualTo(4);
        assertThat(workflows.admin().children(run.id())).hasSize(5);
    }
}
