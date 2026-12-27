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
                .method((input, flow) -> {
                    flow.step("work", () -> failFor(input, "step"));
                    flow.awaitAny("go", Wait.signalWhere(Go.class, _ -> {
                        failFor(input, "filter");
                        return true;
                    }));
                    failFor(input, "method");
                    return "fine";
                }),
            Workflow.forSpec(Expiring.class)
                .method((_, flow) -> goOr("none", flow, Duration.ofHours(1))),
            Workflow.forSpec(Observed.class)
                .method((input, flow) -> flow.step("work", () -> {
                    call("observed");
                    return input + "!";
                })),
            Workflow.forSpec(Slow.class)
                .method((_, flow) -> flow.step("work", StepOptions.defaults().timeout(Duration.ofMillis(50)), () -> {
                    new CountDownLatch(1).await();
                    return "never";
                })),
            Workflow.forSpec(Interrupted.class)
                .method((_, flow) -> {
                    String done = flow.step("work", () -> {
                        Runnable action = during.getAndSet(null);
                        if (action != null) {
                            action.run();
                        }
                        call("work-" + flow.businessKey());
                        return "done";
                    });
                    flow.step("after", () -> call("after-" + flow.businessKey()));
                    return done;
                }),
            Workflow.forSpec(Undoing.class)
                .method((_, flow) -> {
                    flow.step("book", () -> log.add("book"));
                    flow.compensate("unbook", () -> log.add("unbook"));
                    Flow.Fork<Boolean> left = flow.fork("beside", branch -> {
                        boolean added = branch.step("left", () -> log.add("left"));
                        branch.compensate("unleft", () -> log.add("unleft"));
                        return added;
                    });
                    flow.sleep("wait", Duration.ofMinutes(1));
                    left.join();
                    flow.step("ship", () -> {
                        if (broken.get() > 0) {
                            throw new IllegalStateException("no ship");
                        }
                        log.add("ship");
                    });
                    return "shipped";
                }),
            Workflow.forSpec(Paying.class)
                .method((_, flow) -> {
                    flow.transactVoid("pay", conn -> {
                        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO paid (id) VALUES (?)")) {
                            ps.setString(1, flow.businessKey());
                            ps.executeUpdate();
                        }
                        Runnable action = during.getAndSet(null);
                        if (action != null) {
                            action.run();
                        }
                    });
                    return "paid";
                }),
            Workflow.forSpec(Checked.class)
                .method((_, flow) -> {
                    flow.transactVoid("insert", THREE_TIMES, conn -> {
                        call("insert");
                        try (Statement st = conn.createStatement()) {
                            st.execute("INSERT INTO checked VALUES (1)");
                        }
                    });
                    return "inserted";
                }),
            Workflow.forSpec(Parent.class)
                .method((input, flow) ->
                    flow.startChild("call", Child.class, ChildOptions.defaults().businessKey("shared"), input).join()),
            Workflow.forSpec(Twins.class)
                .method((_, flow) -> {
                    ChildOptions twin = ChildOptions.defaults().businessKey("twin");
                    flow.startChild("one", Child.class, twin, "first");
                    return flow.startChild("two", Child.class, twin, "second").join();
                }),
            Workflow.forSpec(Child.class)
                .configure(o -> o.keyUniqueness(KeyUniqueness.FOREVER))
                .method((input, flow) -> {
                    goOr("", flow, Duration.ofMillis(1));
                    return flow.step("work", () -> {
                        if (input.equals("fails") && broken.get() > 0) {
                            throw new IllegalStateException("child failed");
                        }
                        return "child:" + input;
                    });
                }),
            Workflow.forSpec(Flaky.class)
                .method((_, flow) -> {
                    flow.publish(new Stage("TRYING"));
                    return flow.step("work", THREE_TIMES, () -> {
                        if (call("flaky") < 3) {
                            throw new IllegalStateException("not yet");
                        }
                        return "ok";
                    });
                }))
        .build();

    private static final StepOptions THREE_TIMES = StepOptions.defaults()
        .retry(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofMinutes(1)).attempts(3));

    private static void failFor(String input, String what) {
        if (input.equals(what)) {
            throw new IllegalStateException("bad " + what);
        }
    }

    private static String goOr(String other, Flow flow, Duration timeout) {
        try {
            return flow.await("go", Go.class, timeout).value();
        } catch (AwaitTimeoutException _) {
            return other;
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
        List<String> inputs = List.of("step", "filter", "method", "good");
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
