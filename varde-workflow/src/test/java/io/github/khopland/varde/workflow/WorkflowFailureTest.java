package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.workflow.WorkflowObserver.ActivationOutcome;
import io.github.khopland.varde.workflow.WorkflowObserver.StepOutcome;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/** What becomes of a run when its code or the database fails, or someone changes it meanwhile. */
final class WorkflowFailureTest {

    record Go(String value) {}

    record Stage(String name) {}

    interface BadCode extends WorkflowSpec<String, String> {}

    interface Expiring extends WorkflowSpec<String, String> {}

    interface Recovering extends WorkflowSpec<String, String> {}

    interface Slow extends WorkflowSpec<String, String> {}

    interface Interrupted extends WorkflowSpec<String, String> {}

    interface Undoing extends WorkflowSpec<String, String> {}

    interface Paying extends WorkflowSpec<String, String> {}

    interface Checked extends WorkflowSpec<String, String> {}

    interface Parent extends WorkflowSpec<String, String> {}

    interface Twins extends WorkflowSpec<String, String> {}

    interface Child extends WorkflowSpec<String, String> {}

    interface Flaky extends WorkflowSpec<String, String> {}

    interface Observed extends WorkflowSpec<String, String> {}

    private final List<String> log = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, AtomicInteger> calls = new ConcurrentHashMap<>();
    private final AtomicReference<Runnable> during = new AtomicReference<>();
    private final AtomicInteger broken = new AtomicInteger(1);

    private int call(String name) {
        return calls.computeIfAbsent(name, _ -> new AtomicInteger()).incrementAndGet();
    }

    /** What the observer after {@link #FAILING} hears. */
    private final List<Object> observed = new CopyOnWriteArrayList<>();

    private static final WorkflowObserver FAILING = new WorkflowObserver() {
        private static final Scope SCOPE = new Scope() {
            @Override
            public void onError(Throwable error) {
                throw new IllegalStateException("tracing is down");
            }

            @Override
            public void close() {
                throw new IllegalStateException("tracing is down");
            }
        };

        @Override
        public Scope openActivationScope(String workflow, UUID runId, long activation) {
            return SCOPE;
        }

        @Override
        public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long nanos) {
            throw new NoClassDefFoundError("com/example/Metrics");
        }

        @Override
        public Scope openStepScope(String workflow, UUID runId, String stepName) {
            if (workflow.contains("flaky")) {
                return SCOPE;
            }
            throw new NoClassDefFoundError("com/example/Tracing");
        }

        @Override
        public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long nanos) {
            throw new NoClassDefFoundError("com/example/Metrics");
        }
    };

    private final WorkflowObserver recording = new WorkflowObserver() {
        @Override
        public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long nanos) {
            observed.add(outcome);
        }

        @Override
        public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long nanos) {
            observed.add(outcome);
        }
    };

    private final VardeWorkflows workflows = VardeWorkflows.builder()
        .observer(FAILING)
        .observer(recording)
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handlers(
            Workflow.forSpec(BadCode.class)
                .forEachParallel("loop", (run, _) -> {
                    failFor(run, "items");
                    return List.of("a");
                }, String.class, b -> b.doStep("each", (_, _) -> {}))
                .when("branch", (run, _) -> {
                    failFor(run, "condition");
                    return true;
                }, b -> b.doStep("then", (_, _) -> {}))
                .sleep("nap", (run, _) -> {
                    failFor(run, "duration");
                    return Duration.ZERO;
                })
                .child("child", Child.class, (run, _) -> {
                    failFor(run, "input");
                    return "x";
                })
                .await("go", Go.class).where(Go.class, (run, _) -> {
                    failFor(run, "filter");
                    return true;
                })
                .returns((run, _) -> {
                    failFor(run, "output");
                    return "fine";
                }),
            Workflow.forSpec(Expiring.class)
                .await("go", Go.class, Duration.ofHours(1))
                    .onTimeout((run, _) -> {
                        if (run.input().equals("throws")) {
                            throw new IllegalStateException("cannot expire");
                        }
                        return run.input().equals("ends") ? WorkflowDecision.complete("expired") : WorkflowDecision.continueWorkflow();
                    })
                .returns((run, ctx) -> ctx.probe(run, Go.class).map(Go::value).orElse("none")),
            Workflow.forSpec(Recovering.class)
                .step("fetch", String.class, (_, _) -> {
                    call("fetch");
                    throw new IllegalStateException("down");
                }).onError((_, _, _) -> WorkflowDecision.continueWorkflow())
                .sleep("nap", Duration.ofMinutes(1))
                .returns((run, ctx) -> ctx.probe(run, String.class).orElse("without")),
            Workflow.forSpec(Observed.class)
                .step("work", String.class, (run, _) -> {
                    call("observed");
                    return run.input() + "!";
                })
                .returns((run, ctx) -> ctx.probe(run, String.class).orElseThrow()),
            Workflow.forSpec(Slow.class)
                .step("work", String.class, (_, _) -> {
                    new CountDownLatch(1).await();
                    return "never";
                }).timeout(Duration.ofMillis(50))
                .returns(String.class),
            Workflow.forSpec(Interrupted.class)
                .step("work", String.class, (run, _) -> {
                    Runnable action = during.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                    call("work-" + run.businessKey());
                    return "done";
                })
                .doStep("after", (run, _) -> call("after-" + run.businessKey()))
                .returns(String.class),
            Workflow.forSpec(Undoing.class)
                .doStep("book", (_, _) -> log.add("book")).compensate("unbook", (_, _) -> log.add("unbook"))
                .parallel("both",
                    b -> b.doStep("left", (_, _) -> log.add("left")).compensate("unleft", (_, _) -> log.add("unleft")),
                    b -> b.sleep("wait", Duration.ofMinutes(1)))
                .doStep("ship", (_, _) -> {
                    if (broken.get() > 0) {
                        throw new IllegalStateException("no ship");
                    }
                    log.add("ship");
                })
                .returns((_, _) -> "shipped"),
            Workflow.forSpec(Paying.class)
                .transactVoid("pay", (conn, run, _) -> {
                    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO paid (id) VALUES (?)")) {
                        ps.setString(1, run.businessKey());
                        ps.executeUpdate();
                    }
                    Runnable action = during.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                })
                .returns((_, _) -> "paid"),
            Workflow.forSpec(Checked.class)
                .transactVoid("insert", (conn, _, _) -> {
                    call("insert");
                    try (Statement st = conn.createStatement()) {
                        st.execute("INSERT INTO checked VALUES (1)");
                    }
                }).retry(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofMinutes(1)).attempts(3))
                .returns((_, _) -> "inserted"),
            Workflow.forSpec(Parent.class)
                .child("call", Child.class, ChildOptions.defaults().businessKey("shared"), (run, _) -> run.input())
                .returns(String.class),
            Workflow.forSpec(Twins.class)
                .startChild("one", Child.class, ChildOptions.defaults().businessKey("twin"), (_, _) -> "first")
                .startChild("two", Child.class, ChildOptions.defaults().businessKey("twin"), (_, _) -> "second")
                .awaitChild("result", "two")
                .returns(String.class),
            Workflow.forSpec(Child.class)
                .configure(o -> o.keyUniqueness(KeyUniqueness.FOREVER))
                .await("maybe", Go.class, Duration.ofMillis(1))
                .step("work", String.class, (run, _) -> {
                    if (run.input().equals("fails") && broken.get() > 0) {
                        throw new IllegalStateException("child failed");
                    }
                    return "child:" + run.input();
                })
                .returns(String.class),
            Workflow.forSpec(Flaky.class)
                .publish(new Stage("TRYING"))
                .step("work", String.class, (_, _) -> {
                    if (call("flaky") < 3) {
                        throw new IllegalStateException("not yet");
                    }
                    return "ok";
                }).retry(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofMinutes(1)).attempts(3))
                .returns(String.class))
        .build();

    private static void failFor(Workflow.Run<String> run, String what) {
        if (run.input().equals(what)) {
            throw new IllegalStateException("bad " + what);
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(workflows));

    private WorkflowTester tester() {
        return WorkflowTester.of(workflows, ext.tester());
    }

    private RunOutcome<String> run(Class<? extends WorkflowSpec<String, String>> workflow, String key, String input) {
        return tester().runToEnd(workflows.start(workflow, key, input));
    }

    @Test
    void codeThatThrowsFailsOnlyItsOwnRun() {
        List<String> inputs = List.of("items", "condition", "duration", "input", "filter", "output", "good");
        List<RunHandle<String>> runs = inputs.stream().map(input -> workflows.start(BadCode.class, input, input)).toList();
        runs.forEach(run -> run.signal(new Go("x")));
        for (RunHandle<String> run : runs) {
            RunOutcome<String> outcome = tester().runToEnd(run);
            if (run.businessKey().equals("good")) {
                assertThat(outcome).isEqualTo(new RunOutcome.Completed<>("fine"));
            } else {
                assertThat(outcome).as(run.businessKey()).isInstanceOfSatisfying(RunOutcome.Failed.class,
                    failed -> assertThat(failed.error().message()).isEqualTo("bad " + run.businessKey()));
            }
        }
    }

    @Test
    void aTimeoutHandlerDecidesHowTheRunGoesOn() {
        assertThat(run(Expiring.class, "a", "ends")).isEqualTo(new RunOutcome.Completed<>("expired"));
        assertThat(run(Expiring.class, "b", "continues")).isEqualTo(new RunOutcome.Completed<>("none"));
        RunHandle<String> failed = workflows.start(Expiring.class, "c", "throws");
        assertThat(tester().runToEnd(failed)).isInstanceOf(RunOutcome.Failed.class);
        // The handler has not decided, so the wait has no result either
        assertThat(workflows.admin().details(failed.id()).orElseThrow().journal()).extracting(WorkflowAdmin.JournalEntry::status)
            .containsExactly(StepStatus.PENDING);
    }

    @Test
    void aStepWhoseErrorHandlerContinuesIsNotTriedAgain() {
        assertThat(run(Recovering.class, "k", "x")).isEqualTo(new RunOutcome.Completed<>("without"));
        assertThat(calls.get("fetch")).hasValue(1);
    }

    @Test
    void aStepIsInterruptedWhenItsTimeIsUp() {
        assertThat(run(Slow.class, "k", "x")).isInstanceOfSatisfying(RunOutcome.Failed.class,
            failed -> assertThat(failed.error().type()).isEqualTo(TimeoutException.class.getName()));
    }

    @Test
    void aStepIsRetriedAndTheRunShowsItsFailures() {
        RunHandle<String> run = workflows.start(Flaky.class, "k", "x");
        assertThat(tester().drive(run)).isEqualTo(RunStatus.RUNNING);
        WorkflowAdmin.RunInfo info = workflows.admin().run(run.id()).orElseThrow();
        assertThat(info.failedActivations()).isEqualTo(1);
        assertThat(info.error()).isNotNull();
        assertThat(run.query(Stage.class)).contains(new Stage("TRYING"));
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("ok"));
        info = workflows.admin().run(run.id()).orElseThrow();
        assertThat(info.failedActivations()).isZero();
        assertThat(info.error()).isNull();
        assertThat(calls.get("flaky")).hasValue(3);
    }

    @Test
    void anObserverThatThrowsFailsNeitherTheRunNorTheNextObserver() {
        assertThat(run(Observed.class, "k", "x")).isEqualTo(new RunOutcome.Completed<>("x!"));
        assertThat(calls.get("observed")).as("runs of the step").hasValue(1);
        assertThat(observed).containsExactly(StepOutcome.SUCCEEDED, ActivationOutcome.COMPLETED);
    }

    @Test
    void aRunThatIsTerminatedDuringAStepDoesNotGoOn() {
        RunHandle<String> run = workflows.start(Interrupted.class, "a", "x");
        during.set(() -> assertThat(workflows.admin().terminate(run.id(), "stop")).isTrue());
        tester().driveAll();
        assertThat(run.outcome()).contains(new RunOutcome.Terminated<>("stop"));
        assertThat(calls.get("work-a")).hasValue(1);
        assertThat(calls).doesNotContainKey("after-a");
        assertThat(workflows.admin().details(run.id()).orElseThrow().journal()).isEmpty();
        // An operator can take it up again where it was
        assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        assertThat(calls.get("work-a")).hasValue(2);
        assertThat(calls.get("after-a")).hasValue(1);
    }

    @Test
    void aRunThatIsCancelledDuringAStepFinishesTheStepAndUndoesIt() {
        RunHandle<String> run = workflows.start(Interrupted.class, "b", "x");
        during.set(() -> assertThat(run.cancel("changed my mind")).isTrue());
        // The step ends, and the message to cancel comes too late for this run, which has nothing to wait for
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        RunHandle<String> waiting = workflows.start(Undoing.class, "c", "x");
        tester().driveAll();
        assertThat(waiting.cancel("changed my mind")).isTrue();
        assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
        assertThat(tester().runToEnd(waiting)).isEqualTo(new RunOutcome.Cancelled<>("changed my mind"));
        assertThat(log).containsExactly("book", "left", "unleft", "unbook");
        assertThat(waiting.cancel()).isFalse();
    }

    @Test
    void aFailedRunThatIsRetriedRepeatsTheStepsItHasUndone() {
        RunHandle<String> run = workflows.start(Undoing.class, "k", "x");
        assertThat(tester().runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(log).containsExactly("book", "left", "unleft", "unbook");
        broken.set(0);
        log.clear();
        assertThat(workflows.admin().retryFromFailure(run.id())).isTrue();
        assertThat(tester().runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("shipped"));
        assertThat(log).containsExactly("book", "left", "ship");
    }

    @Test
    void theSqlOfAStepCommitsWithTheStepOrNotAtAll() throws Exception {
        execute("CREATE TABLE paid (id text NOT NULL)");
        assertThat(run(Paying.class, "a", "x")).isEqualTo(new RunOutcome.Completed<>("paid"));
        RunHandle<String> run = workflows.start(Paying.class, "b", "x");
        during.set(() -> assertThat(workflows.admin().terminate(run.id(), null)).isTrue());
        tester().driveAll();
        assertThat(run.status()).isEqualTo(RunStatus.TERMINATED);
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT string_agg(id, ',') FROM paid")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("a");
        }
    }

    @Test
    void aCommitThatFailsCountsAsAnAttempt() throws Exception {
        execute("CREATE TABLE checked (id int UNIQUE DEFERRABLE INITIALLY DEFERRED)");
        execute("INSERT INTO checked VALUES (1)");
        RunHandle<String> run = workflows.start(Checked.class, "k", "x");
        for (int failures = 1; failures < 3; failures++) {
            tester().drive(run);
            assertThat(workflows.admin().run(run.id()).orElseThrow().failedActivations()).isEqualTo(failures);
            ext.tester().advanceClock(Duration.ofMinutes(2));
        }
        assertThat(tester().drive(run)).isEqualTo(RunStatus.FAILED);
        assertThat(calls.get("insert")).hasValue(3);
    }

    private void execute(String sql) throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    @Test
    void aChildWhoseKeyIsTakenIsTheRunThatHasIt() {
        RunHandle<String> shared = workflows.start(Child.class, "shared", "first");
        List<RunHandle<String>> parents = List.of(
            workflows.start(Parent.class, "p1", "ignored"), workflows.start(Parent.class, "p2", "ignored"));
        for (RunHandle<String> parent : parents) {
            assertThat(tester().runToEnd(parent)).isEqualTo(new RunOutcome.Completed<>("child:first"));
            assertThat(workflows.admin().children(parent.id())).isEmpty();
        }
        assertThat(shared.status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void childrenOfARunThatHaveTheSameKeyAreOneRun() {
        RunHandle<String> parent = workflows.start(Twins.class, "k", "x");
        assertThat(tester().runToEnd(parent)).isEqualTo(new RunOutcome.Completed<>("child:first"));
        assertThat(workflows.admin().children(parent.id())).hasSize(1);
    }

    @Test
    void aParentFailsWithItsChildAndAsksAgainWhenItIsRetried() {
        RunHandle<String> parent = workflows.start(Parent.class, "p", "fails");
        assertThat(tester().runToEnd(parent)).isInstanceOfSatisfying(RunOutcome.Failed.class,
            failed -> assertThat(failed.error().message()).contains("child failed"));
        broken.set(0);
        WorkflowAdmin.RunInfo child = workflows.admin().children(parent.id()).getFirst();
        assertThat(workflows.admin().retryFromFailure(child.id())).isTrue();
        assertThat(workflows.admin().retryFromFailure(parent.id())).isTrue();
        assertThat(tester().runToEnd(parent)).isEqualTo(new RunOutcome.Completed<>("child:fails"));
        assertThat(workflows.admin().children(parent.id())).hasSize(1);
    }

    @Test
    void whatATransactionStartsAndSignalsHappensWhenItCommits() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            RunHandle<String> run = workflows.on(conn).start(Expiring.class, "tx", "continues");
            assertThat(run.signal(new Go("inside"))).isEqualTo(SignalDelivery.DELIVERED);
            assertThat(workflows.run(Expiring.class, "tx")).isEmpty();
            conn.rollback();
            assertThatThrownBy(run::status).hasMessageContaining("does not exist");

            VardeWorkflows.OnConnection onConnection = workflows.on(conn);
            RunHandle<String> second = onConnection.start(Expiring.class, "tx", "continues");
            second.signal(new Go("inside"));
            conn.commit();
            onConnection.afterCommit();
            RunHandle<String> found = workflows.run(Expiring.class, "tx").orElseThrow();
            assertThat(tester().runToEnd(found)).isEqualTo(new RunOutcome.Completed<>("inside"));
        }
    }

    @Test
    void aSignalWithAKeyIsDeliveredOnce() throws Exception {
        RunHandle<String> run = workflows.start(Undoing.class, "s", "x");
        assertThat(run.signal(Go.class, new Go("1"), "key")).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(run.signal(Go.class, new Go("2"), "key")).isEqualTo(SignalDelivery.DUPLICATE);
        tester().driveAll();
        assertThat(run.signal(Go.class, new Go("3"), "key")).isEqualTo(SignalDelivery.DUPLICATE);
        assertThat(run.signal(Go.class, new Go("4"), "other")).isEqualTo(SignalDelivery.DELIVERED);
        tester().driveAll();
        assertThat(workflows.admin().details(run.id()).orElseThrow().signals()).extracting(WorkflowAdmin.SignalInfo::dedupKey)
            .containsExactly("key", "other");
        assertThat(workflows.signal(RunStore.newId(java.time.Instant.EPOCH), new Go("x"))).isEqualTo(SignalDelivery.NOT_FOUND);
        run.cancel();
        assertThat(tester().runToEnd(run)).isInstanceOf(RunOutcome.Cancelled.class);
        assertThat(run.signal(new Go("late"))).isEqualTo(SignalDelivery.RUN_FINISHED);
    }
}
