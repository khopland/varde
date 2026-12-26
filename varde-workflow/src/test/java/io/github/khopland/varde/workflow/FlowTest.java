package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Workflows that are plain methods. */
final class FlowTest {

    record Order(String customer, int amount) {}

    record Customer(String name, boolean isNew) {}

    record Approval(String by) {}

    record Charge(String id) {}

    record Receipt(String charge, String customer) {}

    record Stage(String name) {}

    record Page<T>(List<T> items) {}

    interface Text extends WorkflowSpec<String, String> {}

    interface Sub extends WorkflowSpec<String, String> {}

    interface Paid extends TopicSpec<String> {}

    private static final JacksonPayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final VardeTestClock clock = new VardeTestClock();
    private final List<String> ran = new CopyOnWriteArrayList<>();
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    /** Does {@code work} on a node with this code. */
    private void release(BiConsumer<VardeWorkflows, WorkflowTester> work, WorkflowHandler<?, ?>... code) {
        VardeWorkflows workflows = VardeWorkflows.of(code);
        try (Varde varde = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .codecs(CODECS)
            .clockOffsetSupplier(clock)
            .handler(TopicHandler.forTopic(Paid.class, task -> {
                handled.add(task.identifier());
                return Decision.success();
            }))
            .configure(workflows)
            .build(); VardeTester tester = VardeTester.of(List.of(varde), clock::advance)) {
            clock.attach(varde);
            tester.setManualProcessing(true);
            varde.start();
            work.accept(workflows, WorkflowTester.of(workflows, tester));
            tester.drain(Paid.class);
        }
    }

    private static WorkflowHandler<String, String> text(Workflow.Method<String, String> method) {
        return Workflow.forSpec(Text.class)
            .configure(options -> options.retryPolicy(RetryPolicy.standard().attempts(1)))
            .method(method);
    }

    private String did(String step) {
        ran.add(step);
        return step;
    }

    // ---- the shape of a workflow ----

    /** The workflow that the guide begins with. */
    private final class OrderFlow implements FlowHandler<Order, Receipt> {
        @Override
        public Receipt run(Order order, Flow flow) {
            Customer customer = flow.step("load", () -> {
                did("load");
                return new Customer(order.customer(), order.amount() > 100);
            });
            if (customer.isNew()) {
                flow.await("approval", Approval.class, Duration.ofDays(2));
            }
            flow.publish(new Stage("charging"));
            Charge charge = flow.step("charge", () -> new Charge(did("charge") + flow.idempotencyKey().length()));
            flow.compensate("refund", () -> did("refund " + charge.id().substring(0, 6)));
            flow.sleep(Duration.ofHours(1));
            flow.push("tell", TaskDraft.of(Paid.class, flow.businessKey(), "x"));
            return flow.transact("paid", conn -> {
                try (var statement = conn.createStatement(); var rows = statement.executeQuery("SELECT 1")) {
                    assertThat(rows.next()).isTrue();
                }
                did("paid");
                return new Receipt(charge.id().substring(0, 6), customer.name());
            });
        }
    }

    @Test
    void aMethodWaitsAndGoesOnWithoutRepeatingItsSteps() {
        AtomicReference<UUID> id = new AtomicReference<>();
        release((workflows, tester) -> {
            RunHandle<Receipt> run = tester.start(OrderFlow.class, "o-1", new Order("anna", 500));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(ran).containsExactly("load");
            run.signal(new Approval("bo"));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(run.query(Stage.class)).contains(new Stage("charging"));
            id.set(run.id());
        }, new OrderFlow());

        release((workflows, tester) -> {
            RunHandle<Receipt> run = workflows.run(OrderFlow.class, id.get()).orElseThrow();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("charge", "anna")));
            assertThat(workflows.admin().details(id.get()).orElseThrow().journal())
                .extracting(WorkflowAdmin.JournalEntry::stepPath, WorkflowAdmin.JournalEntry::name)
                .containsExactly(tuple("load", "load"),
                    tuple("approval", "approval"),
                    tuple("publish", "publish"),
                    tuple("charge", "charge"),
                    tuple("sleep", "sleep"), tuple("tell", "tell"),
                    tuple("paid", "paid"));
            assertThat(workflows.admin().details(id.get()).orElseThrow().journal())
                .allSatisfy(entry -> assertThat(entry.source()).matches("FlowTest\\.java:\\d+"));
        }, new OrderFlow());
        assertThat(ran).containsExactly("load", "charge", "paid");
        assertThat(handled).containsExactly("o-1");
    }

    @Test
    void aCrashAfterEachStepRepeatsNone() {
        release((_, tester) -> assertThat(tester.crashAfterEachStep(OrderFlow.class, "o-2", new Order("bo", 5)))
            .isEqualTo(new Receipt("charge", "bo")), new OrderFlow());
        assertThat(ran).containsExactly("load", "charge", "paid");
    }

    @Test
    void aSignalThatNeverCameFailsTheRunUnlessItIsCaught() {
        release((_, tester) -> {
            RunHandle<Receipt> run = tester.start(OrderFlow.class, "o-3", new Order("anna", 500));
            assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
                assertThat(failed.error().toString()).contains("AwaitTimeoutException", "No signal 'approval'"));
        }, new OrderFlow());

        WorkflowHandler<String, String> patient = text((_, flow) -> {
            try {
                return flow.await("approval", Approval.class, Duration.ofDays(1)).by();
            } catch (AwaitTimeoutException e) {
                flow.sleep(Duration.ofHours(1));
                return "nobody by " + e.deadline().equals(flow.now().minus(Duration.ofHours(1)));
            }
        });
        release((_, tester) -> assertThat(tester.runToEnd(tester.start(Text.class, "t", "x")))
            .isInstanceOfSatisfying(RunOutcome.Completed.class, done -> assertThat((String) done.output()).startsWith("nobody by")),
            patient);
    }

    @Test
    void aLoopMayUseTheSameNameAgain() {
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "loop", "abc");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("A.B.C."));
            assertThat(workflows.admin().details(run.id()).orElseThrow().journal())
                .extracting(WorkflowAdmin.JournalEntry::stepPath)
                .containsExactly("upper", "sleep", "upper#2", "sleep#2", "upper#3", "sleep#3");
        }, text((input, flow) -> {
            StringBuilder out = new StringBuilder();
            for (char c : input.toCharArray()) {
                out.append(flow.step("upper", () -> did(String.valueOf(Character.toUpperCase(c))))).append('.');
                flow.sleep(Duration.ofMinutes(1));
            }
            return out.toString();
        }));
        assertThat(ran).containsExactly("A", "B", "C");
    }

    @Test
    void aResultWithTypeParametersNeedsItsType() {
        release((_, tester) -> assertThat(tester.runToEnd(tester.start(Text.class, "typed", "x")))
            .isEqualTo(new RunOutcome.Completed<>("null 3 Order[customer=a, amount=1]")), text((_, flow) -> {
                List<Order> orders = flow.step("orders", new TypeRef<List<Order>>() {}, () -> List.of(new Order("a", 1)));
                Object nothing = flow.step("nothing", () -> null);
                int three = flow.step("three", () -> 3);
                flow.sleep(Duration.ofHours(1)); // so that they are read back
                return nothing + " " + three + " " + orders.getFirst();
            }));
        for (Object untyped : List.of(List.of(1), new Page<>(List.of(1)))) {
            WorkflowHandler<String, String> code = text((_, flow) -> String.valueOf(flow.<Object>step("page", () -> untyped)));
            release((workflows, tester) -> {
                RunHandle<String> run = tester.start(Text.class, "untyped-" + untyped, "x");
                assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
                assertThat(workflows.admin().run(run.id()).orElseThrow().error().message()).contains("'page'", "TypeRef");
            }, code);
            assertThat(Workflow.runner(code).run("memory", "x")).as("a unit test tells too")
                .isInstanceOf(RunOutcome.Failed.class);
        }
    }

    @Test
    void theTimeIsTheSameEachTimeTheMethodRuns() {
        List<Instant> before = new CopyOnWriteArrayList<>();
        List<Instant> after = new CopyOnWriteArrayList<>();
        release((_, tester) -> tester.runToEnd(tester.start(Text.class, "now", "x")), text((_, flow) -> {
            flow.step("a", () -> did("a"));
            before.add(flow.now());
            flow.sleep(Duration.ofHours(1));
            after.add(flow.now());
            flow.sleep(Duration.ofHours(1));
            return "";
        }));
        assertThat(before).hasSize(3).containsOnly(before.getFirst());
        assertThat(after).hasSize(2).containsOnly(after.getFirst());
        assertThat(after.getFirst()).isAfterOrEqualTo(before.getFirst().plus(Duration.ofHours(1)));
    }

    // ---- failures ----

    @Test
    void aStepIsTriedAgainAndItsLastFailureCanBeCaught() {
        AtomicInteger tries = new AtomicInteger();
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "caught", "x");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("invoice: card declined"));
            assertThat(workflows.admin().details(run.id()).orElseThrow().journal())
                .extracting(WorkflowAdmin.JournalEntry::stepPath, WorkflowAdmin.JournalEntry::status)
                .startsWith(tuple("charge", StepStatus.FAILED));
        }, text((_, flow) -> {
            try {
                return flow.step("charge", StepOptions.defaults().retry(RetryPolicy.standard().attempts(3)), () -> {
                    tries.incrementAndGet();
                    throw new IllegalStateException("card declined");
                });
            } catch (StepFailedException e) {
                flow.sleep(Duration.ofHours(1)); // so that the failure is read back
                return flow.step("invoice", () -> did("invoice")) + ": " + e.error().message();
            }
        }));
        assertThat(tries).hasValue(3);
        assertThat(ran).containsExactly("invoice");
    }

    @Test
    void aFailedRunUndoesItsStepsAndGoesOnAtTheStepThatFailed() {
        AtomicBoolean carrierDown = new AtomicBoolean(true);
        WorkflowHandler<String, String> saga = text((_, flow) -> {
            flow.step("check", () -> did("check"));
            String reserved = flow.step("reserve", () -> did("reserve"));
            flow.compensate("release", () -> did("undo " + reserved));
            flow.sleep(Duration.ofHours(1));
            flow.step("charge", () -> did("charge"));
            flow.compensate("refund", () -> did("undo charge"));
            try {
                flow.step("ship", () -> {
                    if (carrierDown.get()) {
                        throw new IllegalStateException("carrier down");
                    }
                    did("ship");
                });
            } finally {
                flow.step("log", () -> did("log"));
            }
            return "shipped";
        });
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "saga", "x");
            assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
                assertThat(failed.error().message()).isEqualTo("carrier down"));
            assertThat(ran).containsExactly("check", "reserve", "charge", "log", "undo charge", "undo reserve");

            ran.clear();
            carrierDown.set(false);
            assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("shipped"));
            assertThat(ran).as("check was not undone").containsExactly("reserve", "charge", "ship", "log");

            ran.clear();
            assertThat(workflows.admin().resetToStep(run.id(), "ship")).isTrue();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("shipped"));
            assertThat(ran).containsExactly("ship", "log");
        }, saga);
    }

    @Test
    void anExceptionOfTheMethodFailsTheRunAtOnce() {
        AtomicInteger times = new AtomicInteger();
        release((_, tester) -> assertThat(tester.runToEnd(tester.start(Text.class, "throws", "x")))
            .isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
                assertThat(failed.error().toString()).isEqualTo("java.io.IOException: not for sale")),
            Workflow.forSpec(Text.class).method((_, flow) -> {
                flow.step("a", () -> did("a"));
                times.incrementAndGet();
                throw new java.io.IOException("not for sale");
            }));
        assertThat(ran).containsExactly("a");
        assertThat(times).as("once to fail, and once to find what to undo").hasValue(2);
    }

    @Test
    void aCancelledRunIsUndone() {
        release((_, tester) -> {
            RunHandle<Receipt> run = tester.start(OrderFlow.class, "o-4", new Order("bo", 5));
            tester.drive(run);
            run.cancel("changed my mind");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Cancelled<>("changed my mind"));
        }, new OrderFlow());
        assertThat(ran).containsExactly("load", "charge", "refund charge");
    }

    @Test
    void aMethodCannotSwallowThatItMustWait() {
        release((_, tester) -> assertThat(tester.runToEnd(tester.start(Text.class, "swallow", "x")))
            .isEqualTo(new RunOutcome.Completed<>("done")), text((_, flow) -> {
                try {
                    flow.sleep(Duration.ofHours(1));
                } catch (Throwable t) {
                    ran.add("caught " + t.getClass().getSimpleName());
                    flow.step("not now", () -> did("not now"));
                }
                flow.step("later", () -> did("later"));
                return "done";
            }));
        assertThat(ran).containsExactly("caught Halt", "later");
    }

    // ---- beside the method ----

    @Test
    void branchesRunAtTheSameTimeAndWaitOnTheirOwn() {
        CountDownLatch both = new CountDownLatch(2);
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "forks", "ab");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("A1 B2 "));
            assertThat(workflows.admin().details(run.id()).orElseThrow().journal())
                .extracting(WorkflowAdmin.JournalEntry::stepPath)
                .containsExactlyInAnyOrder("letter", "letter/upper", "letter/sleep", "letter/count",
                    "letter#2", "letter#2/upper", "letter#2/sleep", "letter#2/count");
        }, text((input, flow) -> {
            List<Flow.Fork<String>> forks = new ArrayList<>();
            for (int i = 0; i < input.length(); i++) {
                String letter = input.substring(i, i + 1);
                int number = i + 1;
                forks.add(flow.fork("letter", branch -> {
                    String upper = branch.step("upper", () -> {
                        both.countDown();
                        both.await(); // which needs both at the same time
                        return did(letter.toUpperCase(java.util.Locale.ROOT));
                    });
                    branch.sleep(Duration.ofHours(number));
                    return upper + branch.step("count", () -> Integer.valueOf(did("" + number)));
                }));
            }
            StringBuilder out = new StringBuilder();
            forks.forEach(fork -> out.append(fork.join()).append(' '));
            return out.toString();
        }));
        assertThat(ran).containsExactlyInAnyOrder("A", "B", "1", "2");
    }

    @Test
    void aBranchThatFailsThrowsWhereItIsJoinedAndIsNotForgotten() {
        Flow.Branch<String> fails = branch -> branch.step("work", () -> {
            throw new IllegalStateException("broken");
        });
        release((_, tester) -> {
            RunHandle<String> caught = tester.start(Text.class, "caught", "join");
            RunHandle<String> forgotten = tester.start(Text.class, "forgotten", "forget");
            assertThat(tester.runToEnd(caught)).isEqualTo(new RunOutcome.Completed<>("side/work"));
            assertThat(tester.runToEnd(forgotten)).isInstanceOfSatisfying(RunOutcome.Failed.class,
                failed -> assertThat(failed.error().message()).isEqualTo("broken"));
        }, text((input, flow) -> {
            Flow.Fork<String> side = flow.fork("side", fails);
            try {
                return input.equals("join") ? side.join() : "fine";
            } catch (StepFailedException e) {
                flow.sleep(Duration.ofHours(1));
                return e.step();
            }
        }));
    }

    @Test
    void childrenGiveTheirResultOrTheirFailure() {
        release((_, tester) -> assertThat(tester.runToEnd(tester.start(Text.class, "parent", "x")))
            .isEqualTo(new RunOutcome.Completed<>("child of x, true")), text((input, flow) -> {
                Flow.Fork<String> bad = flow.startChild("bad", Sub.class, "bad");
                String good = flow.child("good", Sub.class, input);
                try {
                    return bad.join();
                } catch (StepFailedException e) {
                    flow.sleep(Duration.ofHours(1));
                    return good + ", " + String.valueOf(e.error().message()).contains("bad child");
                }
            }), Workflow.forSpec(Sub.class).method((input, flow) -> {
                flow.sleep(Duration.ofMinutes(1));
                if (input.equals("bad")) {
                    throw new IllegalArgumentException("bad child");
                }
                return "child of " + input;
            }));
    }

    @Test
    void aRunStartsOverWithNewInput() {
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "again", "a");
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("aaa"));
            assertThat(workflows.admin().run(run.id()).orElseThrow().generation()).isEqualTo(2);
        }, text((input, flow) -> {
            flow.step("work", () -> did(input));
            if (input.length() < 3) {
                throw flow.continueAsNew(input + "a");
            }
            return input;
        }));
        assertThat(ran).containsExactly("a", "aa", "aaa");
    }

    @Test
    void waitsForTheFirstOfSeveral() {
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "any", "x");
            tester.drive(run);
            assertThat(workflows.admin().signalNames("text").orElseThrow()).containsExactly("approval");
            run.signal(new Approval("nobody"));
            run.signal(new Approval("bo"));
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("bo"));
            RunHandle<String> late = tester.start(Text.class, "late", "x");
            assertThat(tester.runToEnd(late)).isEqualTo(new RunOutcome.Completed<>("late"));
        }, text((_, flow) -> switch (flow.awaitAny("first",
            Wait.signalWhere(Approval.class, a -> !a.by().equals("nobody")), Wait.timer(Duration.ofHours(1)))) {
            case WaitResult.Signalled signal -> String.valueOf(signal.payload(Approval.class).by());
            case WaitResult.TimedOut _ -> "late";
        }));
    }

    // ---- code that changes ----

    /** Leaves a run of {@code before} waiting, and gives it to a node with {@code after}. */
    private void change(
        Workflow.Method<String, String> before, Workflow.Method<String, String> after,
        BiConsumer<VardeWorkflows, RunHandle<String>> check
    ) {
        AtomicReference<UUID> id = new AtomicReference<>();
        release((_, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "changing", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            id.set(run.id());
        }, text(before));
        release((workflows, tester) -> {
            tester.advance(Duration.ofHours(2));
            RunHandle<String> run = workflows.run(Text.class, id.get()).orElseThrow();
            ReplayResult replay = workflows.admin().replay(run.id()).orElseThrow();
            tester.drive(run);
            assertThat(replay.compatible()).as("a replay tells: %s", replay).isEqualTo(run.status() != RunStatus.STUCK);
            check.accept(workflows, run);
        }, text(after));
    }

    private static String error(VardeWorkflows workflows, RunHandle<?> run) {
        assertThat(run.status()).isEqualTo(RunStatus.STUCK);
        WorkflowError error = workflows.admin().run(run.id()).orElseThrow().error();
        assertThat(error.type()).isEqualTo(CodeChangedException.class.getName());
        return String.valueOf(error.message());
    }

    private String chargeAndWait(Flow flow) {
        flow.step("load", () -> did("load"));
        flow.step("charge", () -> did("charge"));
        flow.sleep(Duration.ofHours(1));
        return flow.step("ship", () -> did("ship"));
    }

    @Test
    void aStepThatIsNewStopsTheRunAndNamesBothLines() {
        change((_, flow) -> chargeAndWait(flow), (_, flow) -> {
            flow.step("load", () -> did("load"));
            flow.step("score", () -> did("score"));
            flow.step("charge", () -> did("charge"));
            flow.sleep(Duration.ofHours(1));
            return flow.step("ship", () -> did("ship"));
        }, (workflows, run) -> {
            assertThat(error(workflows, run))
                .contains("VRD-E601")
                .containsPattern("'load' \\(FlowTest\\.java:\\d+\\)")
                .containsPattern("step 'charge' at FlowTest\\.java:\\d+")
                .containsPattern("now does step 'score' at FlowTest\\.java:\\d+");
            WorkflowError persisted = workflows.admin().run(run.id()).orElseThrow().error();
            assertThat(persisted).isNotNull();
            assertThat(persisted.diagnostic()).isNotNull();
            assertThat(persisted.diagnostic().code()).isEqualTo("VRD-E601");
            ReplayResult replay = workflows.admin().replay(run.id()).orElseThrow();
            assertThat(replay.problems()).singleElement().satisfies(problem -> {
                assertThat(problem.kind()).isEqualTo(ReplayResult.Kind.CODE_CHANGED);
                assertThat(problem.stepPath()).isEqualTo("charge");
            });
        });
        assertThat(ran).as("nothing ran with the wrong code").containsExactly("load", "charge");
    }

    @Test
    void aStepThatIsGoneStopsTheRun() {
        change((_, flow) -> chargeAndWait(flow), (_, flow) -> flow.step("load", () -> did("load")),
            (workflows, run) -> assertThat(error(workflows, run)).contains("step 'charge'", "now ends without it"));
        assertThat(ran).containsExactly("load", "charge");
    }

    @Test
    void aMethodThatThrowsWhereItWentOnBeforeStopsTheRunInsteadOfUndoingIt() {
        change((_, flow) -> chargeAndWait(flow), (_, flow) -> {
            flow.step("load", () -> did("load"));
            throw new IllegalStateException("bug");
        }, (workflows, run) -> assertThat(error(workflows, run))
            .containsPattern("now throws java.lang.IllegalStateException: bug at FlowTest\\.java:\\d+"));
    }

    @Test
    void aChoiceThatIsNotTheSameStopsTheRunUntilItIs() {
        AtomicBoolean vip = new AtomicBoolean(true);
        WorkflowHandler<String, String> code = text((_, flow) -> {
            if (vip.get()) { // which it should have read in a step
                flow.step("gift", () -> did("gift"));
            }
            flow.sleep(Duration.ofHours(1));
            return "done";
        });
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "choice", "x");
            tester.drive(run);
            vip.set(false);
            tester.advance(Duration.ofHours(2));
            tester.drive(run);
            assertThat(error(workflows, run)).contains("VRD-E601", "step 'gift'", "now does sleep 'sleep'");
            vip.set(true);
            assertThat(workflows.admin().revive(run.id())).isTrue();
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        }, code);
        assertThat(ran).containsExactly("gift");
    }

    @Test
    void aBranchThatChangesStopsTheRun() {
        change((_, flow) -> flow.<String>fork("side", this::chargeAndWait).join(), (_, flow) -> flow.<String>fork("side", side -> {
            side.step("charge", () -> did("charge"));
            return "";
        }).join(), (workflows, run) -> assertThat(error(workflows, run)).contains("step 'side/load'", "step 'side/charge'"));
    }

    @Test
    void aPatchLeavesRunsThatHadGonePastItAsTheyWere() {
        Workflow.Method<String, String> patched = (_, flow) -> {
            flow.step("load", () -> did("load"));
            if (flow.patched("fraud")) {
                flow.step("score", () -> did("score"));
            }
            flow.step("charge", () -> did("charge"));
            flow.sleep(Duration.ofHours(1));
            return flow.step("ship", () -> did("ship"));
        };
        change((_, flow) -> chargeAndWait(flow), patched, (workflows, run) -> {
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>("ship"));
            assertThat(workflows.admin().replay(run.id()).orElseThrow().patches()).containsEntry("fraud", false);
        });
        assertThat(ran).containsExactly("load", "charge", "ship");
    }

    @Test
    void aPatchCanGoWhenAllRunsTakeItsSteps() {
        change((_, flow) -> {
            flow.step("load", () -> did("load"));
            if (flow.patched("fraud")) {
                flow.step("score", () -> did("score"));
            }
            flow.sleep(Duration.ofHours(1));
            return "";
        }, (_, flow) -> {
            flow.step("load", () -> did("load"));
            flow.step("score", () -> did("score"));
            flow.sleep(Duration.ofHours(1));
            return "done";
        }, (_, run) -> assertThat(run.outcome()).contains(new RunOutcome.Completed<>("done")));
        assertThat(ran).containsExactly("load", "score");
    }

    @Test
    void aPatchInFrontOfAnotherLeavesThatAsItWas() {
        change((_, flow) -> {
            if (flow.patched("second")) {
                flow.step("b", () -> did("b"));
            }
            flow.sleep(Duration.ofHours(1));
            return "";
        }, (_, flow) -> {
            if (flow.patched("first")) {
                flow.step("a", () -> did("a"));
            }
            if (flow.patched("second")) {
                flow.step("b", () -> did("b"));
            }
            flow.sleep(Duration.ofHours(1));
            return "done";
        }, (_, run) -> assertThat(run.outcome()).contains(new RunOutcome.Completed<>("done")));
        assertThat(ran).containsExactly("b");
    }

    @Test
    void anErrorIsTriedAgainAndThenStopsTheRunWithoutUndoingIt() {
        AtomicInteger times = new AtomicInteger();
        AtomicBoolean broken = new AtomicBoolean(true);
        release((workflows, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "error", "x");
            for (int i = 0; i < 3; i++) {
                tester.drive(run);
                tester.advance(Duration.ofMinutes(1));
            }
            assertThat(run.status()).isEqualTo(RunStatus.STUCK);
            assertThat(times).hasValue(2);
            broken.set(false);
            workflows.admin().revive(run.id());
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        }, Workflow.forSpec(Text.class).configure(o -> o.retryPolicy(RetryPolicy.standard().attempts(2))).method((_, flow) -> {
            flow.step("a", () -> did("a"));
            flow.compensate("undo", () -> did("undo a"));
            if (broken.get()) {
                times.incrementAndGet();
                throw new NoClassDefFoundError("gone");
            }
            return "done";
        }));
        assertThat(ran).containsExactly("a");
    }

    @Test
    void aMethodThatIsStoppedAtItsDeadlineRunsAgain() {
        AtomicBoolean hangs = new AtomicBoolean();
        release((_, tester) -> {
            RunHandle<String> run = tester.start(Text.class, "slow", "x");
            tester.drive(run);
            hangs.set(true);
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        }, Workflow.forSpec(Text.class).configure(o -> o.activationDeadline(Duration.ofMillis(300))).method((_, flow) -> {
            flow.step("a", () -> did("a"));
            if (hangs.getAndSet(false)) {
                new CountDownLatch(1).await(); // before it gets to the sleep that is recorded
            }
            flow.sleep(Duration.ofHours(1));
            return "done";
        }));
        assertThat(ran).containsExactly("a");
    }

    // ---- wrong use ----

    @Test
    void aFlowIsRefusedInsideAStepAndOnOtherThreads() {
        assertThat(Workflow.runner(text((_, flow) -> flow.step("outer", () -> flow.step("inner", () -> "x")))).run("k", "x"))
            .isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
                assertThat(failed.error().message()).contains("VRD-E604", "inside a step"));
        assertThat(Workflow.runner(text((_, flow) -> {
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            Thread.ofVirtual().start(() -> {
                try {
                    flow.step("elsewhere", () -> "x");
                } catch (Throwable t) {
                    thrown.set(t);
                }
            }).join();
            return String.valueOf(thrown.get().getMessage());
        })).run("k", "x")).isInstanceOfSatisfying(RunOutcome.Completed.class, done ->
            assertThat((String) done.output()).contains("flow.fork"));
        for (String name : List.of("a/b", "a#2", " ")) {
            assertThat(Workflow.runner(text((_, flow) -> flow.<String>fork(name, _ -> "").join())).run("k", "x"))
                .isInstanceOf(RunOutcome.Failed.class);
        }
        assertThatThrownBy(() -> Workflow.forSpec(Text.class).sleep("s", Duration.ZERO).method((_, _) -> ""))
            .hasMessageContaining("either steps or a method");
    }

    @Test
    void aWorkflowWithoutAClassIsStartedByName() {
        WorkflowHandler<Order, Receipt> named = Workflow.named("by-name", TypeRef.of(Order.class), TypeRef.of(Receipt.class))
            .method((order, flow) -> {
                flow.await("approval", Approval.class);
                return new Receipt("c", order.customer());
            });
        release((workflows, tester) -> {
            RunHandle<Receipt> run = workflows.start("by-name", "n-1", new Order("anna", 1), Receipt.class);
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(workflows.admin().signal(run.id(), "approval", "{\"by\":\"bo\"}".getBytes(
                java.nio.charset.StandardCharsets.UTF_8), null)).isEqualTo(SignalDelivery.DELIVERED);
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("c", "anna")));
            assertThat(workflows.run("by-name", "n-1", Receipt.class)).isPresent();
            assertThatThrownBy(() -> workflows.start("by-name", "n-2", "text", Receipt.class))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("takes a");
            assertThatThrownBy(() -> workflows.start("by-name", "n-2", null, Order.class))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("returns a");
            assertThatThrownBy(() -> workflows.start("nobody", "n-2", null, Order.class)).hasMessageContaining("not registered");
        }, named);
    }

    @Test
    void runsInMemory() {
        WorkflowRunner<String, String> runner = Workflow.runner(text((input, flow) -> {
            String child = flow.child("sub", Sub.class, input);
            flow.sleep(Duration.ofDays(3));
            flow.push("tell", TaskDraft.of(Paid.class, "p", child));
            return child + flow.await("approval", Approval.class).by();
        })).withChild(Sub.class, input -> input + input).withSignal(new Approval("bo"));
        assertThat(runner.run("k", "a")).isEqualTo(new RunOutcome.Completed<>("aabo"));
        assertThat(runner.pushedTasks()).hasSize(1);
    }
}
