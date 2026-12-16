package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowSignalTest {

    record Order(String id) {}

    record Approval(boolean approved, String by) {}

    static final WorkflowRef<Order, String> ORDERS = WorkflowRef.of("orders", Order.class, String.class);
    static final TopicRef<String> DRIVER = TopicRef.of("flow.orders", String.class);
    static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);
    static final SignalRef<Void> CANCEL = SignalRef.ofVoid("cancel");
    static final SignalRef<Integer> AMOUNT = SignalRef.of("amount", Integer.class);

    private final AtomicReference<WorkflowHandler<Order, String>> body = new AtomicReference<>((flow, order) -> "none");

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(ORDERS,
            WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, order) -> body.get().run(flow, order))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows));

    private FlowTester tester;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
    }

    @Test
    void signalSentBeforeTheWaitIsReceivedAtOnce() throws Exception {
        body.set((flow, order) -> {
            Approval approval = flow.await(APPROVAL);
            return approval.by();
        });
        RunHandle<String> run = tester.start(ORDERS, "early", new Order("early"));
        assertThat(run.signal(APPROVAL, new Approval(true, "ann"))).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>("ann"));
        assertThat(journal(run.id())).containsExactly("12:approval", "3:approval");
        assertThat(count("SELECT count(*) FROM varde.flow_signal WHERE consumed_seq = 2")).isEqualTo(1);
    }

    @Test
    void waitingRunParksWithoutAWakeUpAndASignalWakesIt() throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        body.set((flow, order) -> {
            received.add(flow.await(APPROVAL).by());
            received.add(flow.await(APPROVAL).by());
            return String.join(",", received);
        });
        RunHandle<String> run = tester.start(ORDERS, "parked", new Order("parked"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(nextWakeUp(run)).isNull(); // nothing scheduled: only a signal wakes it
        ext.tester().assertSucceeded(DRIVER, run.id().toString());

        run.signal(APPROVAL, new Approval(true, "a"));
        run.signal(APPROVAL, new Approval(true, "b"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>("a,b"));
        assertThat(received).containsExactly("a", "b"); // both signals woke one activation
    }

    @Test
    void aSignalWakesARunParkedOnATimerWithoutWaitingForTheTimer() {
        body.set((flow, order) -> switch (flow.awaitAny(Wait.signal(APPROVAL), Wait.signal(CANCEL),
            Wait.timer(Duration.ofHours(24)))) {
            case WaitResult.Signalled s when s.is(APPROVAL) -> "approved by " + s.payload(APPROVAL).by();
            case WaitResult.Signalled s -> "cancelled";
            case WaitResult.TimedOut t -> "expired";
            case WaitResult.ChildFinished _ -> "child";
        });
        RunHandle<String> run = tester.start(ORDERS, "fast", new Order("fast"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(nextWakeUp(run)).isNotNull();

        tester.advance(Duration.ofMinutes(5));
        assertThat(run.signal(CANCEL, null)).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>("cancelled"));
    }

    @Test
    void timerCountsFromTheFirstVisitAndLateSignalsStayQueued() throws Exception {
        AtomicReference<Instant> firstVisit = new AtomicReference<>();
        List<WaitResult> results = new CopyOnWriteArrayList<>();
        body.set((flow, order) -> {
            Instant before = flow.now();
            firstVisit.compareAndSet(null, before);
            WaitResult result = flow.awaitAny(Wait.signal(APPROVAL), Wait.timer(Duration.ofHours(24)));
            results.add(result);
            flow.sleep(Duration.ofMinutes(1));
            return result instanceof WaitResult.TimedOut ? "expired" : "approved";
        });
        RunHandle<String> run = tester.start(ORDERS, "slow", new Order("slow"));
        tester.drive(run);
        tester.advance(Duration.ofHours(12));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING); // not due: no activation
        tester.advance(Duration.ofHours(13));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING); // timed out, now sleeping

        run.signal(APPROVAL, new Approval(true, "late"));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("expired"));
        // Every replay reports the deadline recorded when the wait was first reached.
        assertThat(results).hasSizeGreaterThan(1).allSatisfy(r -> assertThat(r).isEqualTo(results.getFirst()));
        Instant at = ((WaitResult.TimedOut) results.getFirst()).at();
        assertThat(Duration.between(firstVisit.get().plus(Duration.ofHours(24)), at)).isBetween(Duration.ZERO,
            Duration.ofSeconds(1));
        assertThat(count("SELECT count(*) FROM varde.flow_signal WHERE consumed_at IS NULL")).isEqualTo(1);
    }

    @Test
    void signalWhereSkipsSignalsThatDoNotMatchAndLeavesThemQueued() {
        body.set((flow, order) -> {
            int big = flow.await(AMOUNT, amount -> amount > 100, Duration.ofDays(1)).orElseThrow();
            int next = flow.await(AMOUNT);
            int last = flow.await(AMOUNT);
            return big + "," + next + "," + last;
        });
        RunHandle<String> run = tester.start(ORDERS, "where", new Order("where"));
        run.signal(AMOUNT, 5);
        run.signal(AMOUNT, 7);
        run.signal(AMOUNT, 500);
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("500,5,7"));
    }

    @Test
    void awaitWithTimeoutReturnsEmptyWhenItTimesOut() {
        body.set((flow, order) -> flow.await(APPROVAL, Duration.ofMinutes(10)).map(Approval::by).orElse("nobody"));
        RunHandle<String> run = tester.start(ORDERS, "timeout", new Order("timeout"));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("nobody"));
    }

    @Test
    void untilDeadlineAndImmediateTimeout() {
        body.set((flow, order) -> {
            WaitResult zero = flow.awaitAny(Wait.signal(APPROVAL), Wait.timer(Duration.ZERO));
            Instant deadline = flow.now().plus(Duration.ofHours(1));
            WaitResult until = flow.awaitAny(Wait.until(deadline), Wait.signal(APPROVAL));
            return zero.getClass().getSimpleName() + "," + (until.equals(new WaitResult.TimedOut(deadline)));
        });
        RunHandle<String> run = tester.start(ORDERS, "deadline", new Order("deadline"));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("TimedOut,true"));
    }

    @Test
    void dedupKeyDeliversASignalOnce() throws Exception {
        body.set((flow, order) -> flow.await(APPROVAL).by());
        RunHandle<String> run = tester.start(ORDERS, "dedup", new Order("dedup"));
        assertThat(run.signal(APPROVAL, new Approval(true, "x"), "evt-1")).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(run.signal(APPROVAL, new Approval(true, "y"), "evt-1")).isEqualTo(SignalDelivery.DUPLICATE);
        assertThat(run.signal(APPROVAL, new Approval(true, "z"), "evt-2")).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(count("SELECT count(*) FROM varde.flow_signal")).isEqualTo(2);
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("x"));
    }

    @Test
    void signalsToFinishedUnknownOrKeyedRuns() {
        RunHandle<String> done = tester.start(ORDERS, "done", new Order("done"));
        tester.runToEnd(done);
        assertThat(done.signal(APPROVAL, new Approval(true, "x"))).isEqualTo(SignalDelivery.RUN_NOT_OPEN);
        assertThat(flows.signal(UUID.randomUUID(), APPROVAL, new Approval(true, "x")))
            .isEqualTo(SignalDelivery.RUN_NOT_OPEN);
        assertThat(flows.signal(ORDERS, "missing", APPROVAL, new Approval(true, "x"), null))
            .isEqualTo(SignalDelivery.RUN_NOT_OPEN);

        body.set((flow, order) -> flow.await(APPROVAL).by());
        RunHandle<String> keyed = flows.start(ORDERS, "keyed", new Order("keyed"),
            StartOptions.builder().keyUniqueness(KeyUniqueness.WHILE_OPEN).build());
        assertThat(flows.signal(ORDERS, "keyed", APPROVAL, new Approval(true, "by-key"), null))
            .isEqualTo(SignalDelivery.DELIVERED);
        assertThat(tester.runToEnd(keyed)).isEqualTo(new RunOutcome.Completed<>("by-key"));
    }

    @Test
    void signalOnACallersConnectionRollsBackWithIt() throws Exception {
        body.set((flow, order) -> flow.await(APPROVAL, Duration.ofHours(1)).map(Approval::by).orElse("none"));
        RunHandle<String> run = tester.start(ORDERS, "tx", new Order("tx"));
        tester.drive(run);
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            VardeFlows.TxClient client = flows.on(conn);
            assertThat(client.signal(run.id(), APPROVAL, new Approval(true, "rolled-back")))
                .isEqualTo(SignalDelivery.DELIVERED);
            conn.rollback();
            client.signal(run.id(), APPROVAL, new Approval(true, "committed"));
            conn.commit();
            client.afterCommit();
        }
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>("committed"));
    }

    @Test
    void waitingForADifferentSignalOnReplayIsNonDeterministic() {
        body.set((flow, order) -> {
            flow.await(APPROVAL);
            flow.sleep(Duration.ofMinutes(1));
            return "ok";
        });
        RunHandle<String> run = tester.start(ORDERS, "drift", new Order("drift"));
        run.signal(APPROVAL, new Approval(true, "x"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        body.set((flow, order) -> {
            flow.await(AMOUNT);
            return "changed";
        });
        tester.advance(Duration.ofMinutes(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        ext.tester().assertDeadLettered(DRIVER, run.id().toString(),
            error -> error.contains("NonDeterminismException") && error.contains("wait 'approval'"));
    }

    @Test
    void aStuckRunKeepsItsSignalsWithoutBeingWoken() throws Exception {
        body.set((flow, order) -> {
            flow.step("parcels", () -> new ArrayList<>(List.of("a")));
            return "never";
        });
        RunHandle<String> run = tester.start(ORDERS, "stuck", new Order("stuck"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        assertThat(run.signal(APPROVAL, new Approval(true, "x"))).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(ext.varde().admin().stats(DRIVER.name()).ready()).isZero();
        assertThat(count("SELECT count(*) FROM varde.flow_signal WHERE consumed_at IS NULL")).isEqualTo(1);
    }

    @Test
    void crashAfterEachStepThroughAWaitThatTimesOut() {
        AtomicInteger charges = new AtomicInteger();
        body.set((flow, order) -> {
            flow.step("charge", charges::incrementAndGet);
            return flow.await(APPROVAL, Duration.ofHours(1)).map(Approval::by).orElse("timed out");
        });
        assertThat(tester.crashAfterEachStep(ORDERS, "crash", new Order("crash"))).isEqualTo("timed out");
        assertThat(charges).hasValue(1);
    }

    @Test
    void emptyAwaitAnyIsRejected() {
        body.set((flow, order) -> flow.awaitAny(List.of()).toString());
        RunHandle<String> run = tester.start(ORDERS, "empty", new Order("empty"));
        assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
            assertThat(failed.error().message()).contains("at least one Wait"));
        assertThatThrownBy(() -> new WaitResult.Signalled(APPROVAL, null).payload(AMOUNT))
            .isInstanceOf(IllegalArgumentException.class);
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    private Instant nextWakeUp(RunHandle<?> run) {
        try {
            return flows.runtime().flowStore().nextDriverRunAt(DRIVER.name(), run.id());
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private List<String> journal(UUID runId) throws Exception {
        List<String> entries = new ArrayList<>();
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT kind, name FROM varde.flow_event WHERE run_id = ? ORDER BY seq")) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    entries.add(rs.getShort(1) + ":" + rs.getString(2));
                }
            }
        }
        return entries;
    }

    private long count(String query) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(query)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
