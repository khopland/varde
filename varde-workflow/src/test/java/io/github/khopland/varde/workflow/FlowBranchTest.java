package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Races, loops over items and lists in workflows that are plain methods. */
final class FlowBranchTest {

    record Go(String value) {}

    record Line(String id) {}

    interface Text extends WorkflowSpec<String, String> {}

    private static final JacksonPayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final VardeTestClock clock = new VardeTestClock();
    private final List<String> ran = new CopyOnWriteArrayList<>();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    /** Does {@code work} on a node with this code. */
    private void release(Workflow.Method<String, String> code, BiConsumer<VardeWorkflows, WorkflowTester> work) {
        VardeWorkflows workflows = VardeWorkflows.of(Workflow.forSpec(Text.class)
            .configure(options -> options.retryPolicy(RetryPolicy.standard().attempts(1))).method(code));
        try (Varde varde = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).clockOffsetSupplier(clock)
                .configure(workflows).build();
             VardeTester tester = VardeTester.of(List.of(varde), clock::advance)) {
            clock.attach(varde);
            tester.setManualProcessing(true);
            varde.start();
            work.accept(workflows, WorkflowTester.of(workflows, tester));
        }
    }

    private String did(String step) {
        ran.add(step);
        return step;
    }

    private static List<String> paths(VardeWorkflows workflows, RunHandle<?> run) {
        return workflows.admin().details(run.id()).orElseThrow().journal().stream().map(WorkflowAdmin.JournalEntry::stepPath).toList();
    }

    private static StepStatus status(VardeWorkflows workflows, RunHandle<?> run, String step) {
        return workflows.admin().details(run.id()).orElseThrow().journal().stream()
            .filter(entry -> entry.stepPath().equals(step)).findFirst().orElseThrow().status();
    }

    private static String error(VardeWorkflows workflows, RunHandle<?> run) {
        return String.valueOf(workflows.admin().run(run.id()).orElseThrow().error());
    }

    // ---- races ----

    /** One branch does a step and waits for a signal, the other for an hour. What comes after it may fail. */
    private String bookOrWait(String input, Flow flow) {
        String first = flow.race("first",
            branch -> {
                branch.step("book", () -> did("book"));
                branch.compensate("unbook", () -> did("unbook"));
                return branch.await("go", Go.class).value();
            },
            branch -> {
                branch.sleep(Duration.ofHours(1));
                return branch.step("late", () -> did("late"));
            });
        flow.step("after", () -> {
            if (input.equals("fails")) {
                throw new IllegalStateException("after");
            }
            did("after");
        });
        flow.sleep(Duration.ofHours(3));
        return first;
    }

    @Test
    void theFirstBranchToEndWinsARace() {
        release(this::bookOrWait, (workflows, tester) -> {
            RunHandle<String> told = tester.start(Text.class, "told", "x");
            assertThat(tester.drive(told)).isEqualTo(RunStatus.WAITING);
            assertThat(status(workflows, told, "first")).isEqualTo(StepStatus.PENDING);
            told.signal(new Go("signal"));
            assertThat(tester.runToEnd(told)).isEqualTo(new RunOutcome.Completed<>("signal"));
            assertThat(status(workflows, told, "first")).isEqualTo(StepStatus.OK);
            assertThat(paths(workflows, told)).containsExactlyInAnyOrder("first", "first/0/book", "first/1/sleep", "first/0/go", "after", "sleep");

            RunHandle<String> late = tester.start(Text.class, "late", "x");
            assertThat(tester.runToEnd(late)).isEqualTo(new RunOutcome.Completed<>("late"));
        });
        assertThat(ran).containsExactly("book", "after", "book", "late", "after");
    }

    @Test
    void whatTheLosersHaveDoneIsUndoneOnlyIfTheRunFails() {
        release(this::bookOrWait, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "fails");
            assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
            assertThat(ran).containsExactly("book", "late", "unbook");
        });
    }

    @Test
    void aCrashAfterEachStepGivesTheSameWinner() {
        release(this::bookOrWait, (_, tester) -> {
            assertThat(tester.crashAfterEachStep(Text.class, "r", "x")).isEqualTo("late");
        });
        assertThat(ran).containsExactly("book", "late", "after");
    }

    @Test
    void theWinnerStaysWhenTheOtherBranchCouldEndLater() {
        AtomicReference<UUID> id = new AtomicReference<>();
        release(this::bookOrWait, (_, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            tester.advance(Duration.ofHours(1).plusSeconds(1));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING); // in the sleep at the end
            id.set(run.id());
        });
        release(this::bookOrWait, (workflows, tester) -> {
            RunHandle<String> run = workflows.run(Text.class, id.get()).orElseThrow();
            run.signal(new Go("too late"));
            assertThat(workflows.admin().replay(run.id()).orElseThrow().compatible()).isTrue();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("late"));
        });
        assertThat(ran).containsExactly("book", "late", "after");
    }

    @Test
    void theOthersAreInterrupted() {
        CountDownLatch working = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        release((_, flow) -> flow.race("first",
            branch -> branch.step("slow", () -> {
                working.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    interrupted.set(true);
                    throw e;
                }
                return "slow";
            }),
            branch -> branch.step("fast", () -> {
                working.await();
                return "fast";
            })), (workflows, tester) -> {
                RunHandle<String> run = tester.start(Text.class, "r", "x");
                assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("fast"));
                assertThat(paths(workflows, run)).containsExactly("first", "first/1/fast");
            });
        assertThat(interrupted).isTrue();
    }

    @Test
    void aBranchThatThrowsEndsTheRace() {
        AtomicBoolean broken = new AtomicBoolean(true);
        release((_, flow) -> flow.race("first",
            branch -> branch.await("go", Go.class).value(),
            branch -> branch.step("work", () -> {
                if (broken.get()) {
                    throw new IllegalStateException("broken");
                }
                return "fixed";
            }),
            branch -> branch.await("go", Go.class).value()), (workflows, tester) -> {
                RunHandle<String> run = tester.start(Text.class, "r", "x");
                assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class,
                    failed -> assertThat(failed.error().message()).isEqualTo("broken"));

                // and it starts again for a new try, in which another may win
                assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
                assertThat(status(workflows, run, "first")).isEqualTo(StepStatus.PENDING);
                broken.set(false);
                assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("fixed"));
            });
    }

    @Test
    void aRaceCanBeInABranchOfAnother() {
        release((_, flow) -> flow.race("outer",
            branch -> branch.race("inner",
                deep -> deep.await("go", Go.class).value(),
                deep -> {
                    deep.sleep(Duration.ofHours(1));
                    return "inner";
                }),
            branch -> {
                branch.sleep(Duration.ofHours(2));
                return "outer";
            }), (workflows, tester) -> {
                RunHandle<String> run = tester.start(Text.class, "r", "x");
                assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("inner"));
                assertThat(paths(workflows, run)).containsExactlyInAnyOrder("outer", "outer/0/inner", "outer/0/inner/1/sleep", "outer/1/sleep");
            });
    }

    @Test
    void aRaceThatWasAForkStopsTheRun() {
        AtomicReference<UUID> id = new AtomicReference<>();
        release((_, flow) -> flow.fork("side", branch -> branch.await("go", Go.class).value()).join(), (_, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            id.set(run.id());
        });
        release((_, flow) -> flow.race("side", branch -> branch.await("go", Go.class).value(), _ -> "b"), (workflows, tester) -> {
            RunHandle<String> run = workflows.run(Text.class, id.get()).orElseThrow();
            run.signal(new Go("x"));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
            assertThat(error(workflows, run)).contains("fork 'side'", "race 'side'");
        });
    }

    // ---- several branches ----

    private static Flow.Branch<String> work(String name) {
        return branch -> branch.step("work", () -> {
            if (name.startsWith("bad")) {
                throw new IllegalStateException(name);
            }
            return name;
        });
    }

    @Test
    void joinsSeveralBranches() {
        release((input, flow) -> {
            try {
                return String.join("+", flow.joinAll(Pattern.compile(",").splitAsStream(input).map(name -> flow.fork("side", work(name))).toList()));
            } catch (StepFailedException e) {
                flow.sleep(Duration.ofHours(1));
                return e.error().message() + " and " + e.getSuppressed().length + " more";
            }
        }, (_, tester) -> {
            assertThat(tester.runToEnd(tester.start(Text.class, "good", "a,b,c"))).isEqualTo(new RunOutcome.Completed<>("a+b+c"));
            assertThat(tester.runToEnd(tester.start(Text.class, "bad", "a,bad1,c,bad2")))
                .isEqualTo(new RunOutcome.Completed<>("bad1 and 1 more"));
        });
    }

    // ---- items ----

    @Test
    void noMoreItemsThanTheLimitHaveBegunAndNotEnded() {
        AtomicInteger open = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        release((_, flow) -> String.join(",", flow.mapParallel("item", IntStream.range(0, 7).boxed().toList(), 3, (branch, item) -> {
            branch.step("begin", () -> {
                did("begin " + item);
                most.accumulateAndGet(open.incrementAndGet(), Math::max);
            });
            branch.sleep(Duration.ofMinutes(1));
            return branch.step("end", () -> {
                open.decrementAndGet();
                return "i" + item;
            });
        })), (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(ran).containsExactlyInAnyOrder("begin 0", "begin 1", "begin 2");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("i0,i1,i2,i3,i4,i5,i6"));
            assertThat(paths(workflows, run)).contains("item", "item[0]/begin", "item[6]/end").hasSize(22);
            assertThat(ran).hasSize(7);
            assertThat(tester.crashAfterEachStep(Text.class, "crashing", "x")).isEqualTo("i0,i1,i2,i3,i4,i5,i6");
        });
        assertThat(most).hasValue(3);
        assertThat(ran).hasSize(14);
    }

    @Test
    void itemsThatWaitHoldNoOthersBackWithoutALimit() {
        release((_, flow) -> {
            flow.forEachParallel("item", IntStream.range(0, 100).boxed().toList(), (branch, item) -> {
                branch.sleep(Duration.ofMinutes(1));
                branch.step("work", () -> did("" + item));
            });
            flow.forEachParallel("none", List.of(), 2, (_, _) -> did("none"));
            return "done";
        }, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(paths(workflows, run)).hasSize(101);
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        });
        assertThat(ran).hasSize(100).doesNotContain("none");
    }

    @Test
    void anItemThatFailsLetsNoOtherBegin() {
        AtomicBoolean broken = new AtomicBoolean(true);
        release((_, flow) -> {
            List<String> all = flow.mapParallel("item", List.of("a", "bad", "c", "d"), 1, (branch, item) -> {
                String done = branch.step("work", () -> {
                    if (item.equals("bad") && broken.get()) {
                        throw new IllegalStateException(item);
                    }
                    return did(item);
                });
                branch.compensate("undo", () -> did("undo " + item));
                return done;
            });
            return String.join(",", all);
        }, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
            assertThat(ran).containsExactly("a", "undo a");

            broken.set(false);
            assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("a,bad,c,d"));
            assertThat(ran).containsExactly("a", "undo a", "a", "bad", "c", "d");
        });
    }

    @Test
    void aRetryTriesAllItemsThatFailedAtTheSameTime() {
        AtomicBoolean broken = new AtomicBoolean(true);
        CountDownLatch all = new CountDownLatch(3);
        release((_, flow) -> String.join(",", flow.mapParallel("item", List.of("a", "b", "c"), (branch, item) ->
            branch.step("work", () -> {
                all.countDown();
                all.await();
                if (broken.get() && !item.equals("b")) {
                    throw new IllegalStateException(item);
                }
                return did(item);
            }))), (workflows, tester) -> {
                RunHandle<String> run = tester.start(Text.class, "r", "x");
                assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class,
                    failed -> assertThat(failed.error().message()).isEqualTo("a"));
                broken.set(false);
                assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
                assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("a,b,c"));
            });
        assertThat(ran).containsExactlyInAnyOrder("a", "b", "c");
    }

    @Test
    void otherItemsThanTheRunRecordedStopIt() {
        AtomicInteger items = new AtomicInteger(2);
        release((_, flow) -> {
            flow.forEachParallel("item", IntStream.range(0, items.get()).boxed().toList(), (branch, _) -> branch.sleep(Duration.ofHours(1)));
            return "done";
        }, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            items.set(3);
            tester.advance(Duration.ofHours(2));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
            assertThat(error(workflows, run)).contains("loop over 2 items 'item'", "loop over 3 items 'item'");
        });
    }

    @Test
    void aRunCanBeResetIntoALoopOrARace() {
        release(this::bookOrWait, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("late"));
            assertThat(workflows.admin().resetToStep(run.id(), "first/1/late")).isTrue();
            assertThat(status(workflows, run, "first")).isEqualTo(StepStatus.PENDING);
            run.signal(new Go("signal"));
            RunOutcome<String> again = tester.runToEnd(run);
            assertThat(again).isIn(new RunOutcome.Completed<>("late"), new RunOutcome.Completed<>("signal")); // both can end now

            WorkflowAdmin.ForkResult copy = workflows.admin().forkFromStep(run.id(), WorkflowAdmin.ForkOptions.builder().rewindToStep("after").build());
            assertThat(tester.runToEnd(workflows.run(Text.class, copy.runId()).orElseThrow())).isEqualTo(again);
        });
    }

    // ---- lists ----

    @Test
    void aStepCanGiveAListWithoutATypeRef() {
        AtomicBoolean newCode = new AtomicBoolean();
        release((_, flow) -> {
            Flow.Code<List<Line>> find = () -> List.of(new Line("a"), new Line("b"));
            List<Line> lines = newCode.get() ? flow.stepList("lines", Line.class, find) : flow.step("lines", new TypeRef<List<Line>>() {}, find);
            List<Line> more = flow.transactList("more", Line.class, _ -> List.of(new Line("c")));
            flow.sleep(Duration.ofHours(1));
            return lines.getLast().id() + more.getFirst().id();
        }, (_, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "r", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            newCode.set(true); // which reads what the old code recorded
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("bc"));
        });
    }
}
