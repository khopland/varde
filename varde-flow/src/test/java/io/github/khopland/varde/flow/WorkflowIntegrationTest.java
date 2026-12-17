package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowIntegrationTest {

    record Order(String id, long cents) {}

    record Charge(String id, long cents) {}

    record Receipt(String orderId, String chargeId, int parcels) {}

    record Parcel(String sku) {}

    interface Payments {
        Charge charge(String orderId, long cents);
    }

    interface Warehouse {
        List<Parcel> pick(String orderId);
    }

    @VardeName("orders")
    @FunctionalInterface
    interface OrdersWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("short-lived")
    @FunctionalInterface
    interface ShortLivedWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("nope")
    interface UnknownWorkflow extends WorkflowSpec<Order, Receipt> {}

    @VardeName("orders")
    interface MismatchedOrdersWorkflow extends WorkflowSpec<Order, String> {}

    record Stage(String name) {}

    record Counts(Map<String, Integer> values) {}

    record Note(String text) {}

    static final String DRIVER_TOPIC = "flow.orders";

    private final AtomicReference<WorkflowHandler<Order, Receipt>> body =
        new AtomicReference<>((flow, order) -> new Receipt(order.id(), "none", 0));

    private final VardeFlows flows = VardeFlows.builder()
        .handler((OrdersWorkflow) (flow, order) -> body.get().run(flow, order))
        .overrideWorkflowOptions(OrdersWorkflow.class, o -> o
            .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1))
                .attempts(3)
                .deadLetterAt(IllegalArgumentException.class)))
        .handler((ShortLivedWorkflow) (flow, order) -> body.get().run(flow, order))
        .overrideWorkflowOptions(ShortLivedWorkflow.class, o -> o.retention(Duration.ofHours(2)))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows));

    private FlowTester tester;

    @BeforeEach
    void setUp() throws Exception {
        tester = FlowTester.of(flows, ext.tester());
        sql("CREATE TABLE IF NOT EXISTS public.ledger (order_id text NOT NULL, cents bigint NOT NULL)");
    }

    // ---------------------------------------------------------------------------------------------
    // Replay
    // ---------------------------------------------------------------------------------------------

    @Test
    void stepsReplayAcrossActivationsWithStableTimeRandomnessAndKeys() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        AtomicInteger picks = new AtomicInteger();
        List<String> chargeKeys = new CopyOnWriteArrayList<>();
        List<Object> observed = new CopyOnWriteArrayList<>();
        Payments payments = (orderId, cents) -> {
            charges.incrementAndGet();
            chargeKeys.add(Flow.currentIdempotencyKey().orElseThrow());
            return new Charge("ch-" + orderId, cents);
        };
        Warehouse warehouse = orderId -> {
            picks.incrementAndGet();
            return List.of(new Parcel("a"), new Parcel("b"));
        };
        body.set((flow, order) -> {
            Instant started = flow.now();
            UUID token = flow.uuid();
            long nonce = flow.randomLong();
            Charge charge = flow.use(payments).charge(order.id(), order.cents());
            List<Parcel> parcels = flow.use(warehouse).pick(order.id());
            String key = flow.call("reserve", k -> k);
            observed.add(List.of(started, token, nonce, parcels, key, flow.workflowName(), flow.businessKey(),
                flow.workflowVersion()));
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), charge.id(), parcels.size());
        });

        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "order-1", new Order("order-1", 1200));
        assertThat(run.created()).isTrue();
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(run.outcome()).isEmpty();

        tester.advance(Duration.ofMinutes(30));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING); // not due yet: no activation

        tester.advance(Duration.ofMinutes(31));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("order-1", "ch-order-1", 2)));

        assertThat(charges).hasValue(1);
        assertThat(picks).hasValue(1);
        assertThat(chargeKeys).containsExactly("orders/" + run.id() + "/4");
        assertThat(observed).hasSize(2).allSatisfy(o -> assertThat(o).isEqualTo(observed.getFirst()));
        @SuppressWarnings("unchecked")
        List<Object> first = (List<Object>) observed.getFirst();
        assertThat(first.get(4)).isEqualTo("orders/" + run.id() + "/6");
        assertThat(first.subList(5, 8)).containsExactly("orders", "order-1", 1);
        assertThat(journal(run.id())).containsExactly(
            "4:now", "5:uuid", "6:randomLong", "0:Payments.charge", "0:Warehouse.pick", "0:reserve", "2:sleep");
    }

    @Test
    void sleepUntilAndZeroSleepAreTimers() throws Exception {
        body.set((flow, order) -> {
            flow.sleep(Duration.ZERO);
            Instant due = flow.now().plus(Duration.ofDays(2));
            flow.sleepUntil(due);
            return new Receipt(order.id(), flow.now().isBefore(due) ? "early" : "on-time", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "until", new Order("until", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        tester.advance(Duration.ofDays(1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("until", "on-time", 0)));
    }

    @Test
    void publishedStateIsQueryableAndRecordedOnce() throws Exception {
        List<Optional<Stage>> seen = new CopyOnWriteArrayList<>();
        AtomicReference<RunHandle<Receipt>> handle = new AtomicReference<>();
        body.set((flow, order) -> {
            flow.publish(new Stage("CHARGING"));
            flow.publish(new Counts(Map.of("parcels", 2)));
            flow.sleep(Duration.ofMinutes(5));
            seen.add(handle.get().query(Stage.class));
            flow.publish(new Stage("DONE"));
            flow.clearState(Counts.class);
            return new Receipt(order.id(), "c", 2);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "state", new Order("state", 1));
        handle.set(run);
        assertThat(run.query(Stage.class)).isEmpty();
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(run.query(Stage.class)).contains(new Stage("CHARGING"));
        assertThat(run.query(Counts.class)).contains(new Counts(Map.of("parcels", 2)));

        tester.runToEnd(run);
        // The replayed publish("CHARGING") did not overwrite the newer value while the run caught up.
        assertThat(seen).containsExactly(Optional.of(new Stage("CHARGING")));
        assertThat(run.query(Stage.class)).contains(new Stage("DONE"));
        assertThat(run.query(Counts.class)).isEmpty();
    }

    // ---------------------------------------------------------------------------------------------
    // Exactly-once transactions
    // ---------------------------------------------------------------------------------------------

    @Test
    void transactCommitsWithItsJournalEntryAndRollsBackOnFailure() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((flow, order) -> {
            Integer inserted = flow.transact("book", conn -> {
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO public.ledger VALUES (?, ?)")) {
                    ps.setString(1, order.id());
                    ps.setLong(2, order.cents());
                    ps.executeUpdate();
                }
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("database hiccup after the insert");
                }
                return 1;
            });
            flow.transactVoid("audit", conn -> {
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate("INSERT INTO public.ledger VALUES ('audit', 0)");
                }
            });
            flow.sleep(Duration.ofMinutes(1));
            return new Receipt(order.id(), "tx", inserted);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "tx-1", new Order("tx-1", 500));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.RUNNING); // first attempt failed, retry backing off
        assertThat(count("SELECT count(*) FROM public.ledger")).isZero();
        assertThat(journal(run.id())).isEmpty();

        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("tx-1", "tx", 1)));
        assertThat(attempts).hasValue(2);
        assertThat(count("SELECT count(*) FROM public.ledger WHERE order_id = 'tx-1'")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM public.ledger WHERE order_id = 'audit'")).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // Crash at every step
    // ---------------------------------------------------------------------------------------------

    @Test
    void crashAfterEachStepReplaysEveryPrefixOfTheJournal() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        AtomicInteger activations = new AtomicInteger();
        Payments payments = (orderId, cents) -> {
            charges.incrementAndGet();
            return new Charge("ch-" + charges.get(), cents);
        };
        body.set((flow, order) -> {
            activations.incrementAndGet();
            flow.publish(new Stage("START"));
            Instant started = flow.now();
            Charge charge = flow.use(payments).charge(order.id(), order.cents());
            flow.transactVoid("book", conn -> {
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO public.ledger VALUES (?, ?)")) {
                    ps.setString(1, order.id());
                    ps.setLong(2, charge.cents());
                    ps.executeUpdate();
                }
            });
            flow.sleep(Duration.ofHours(2));
            UUID shipment = flow.uuid();
            flow.publish(new Stage("DONE"));
            return new Receipt(order.id(), charge.id() + "@" + started.getEpochSecond() + "/" + shipment, 1);
        });

        Receipt receipt = tester.crashAfterEachStep(OrdersWorkflow.class, "crashy", new Order("crashy", 900));

        assertThat(receipt).isNotNull();
        assertThat(receipt.chargeId()).startsWith("ch-1@");
        assertThat(charges).hasValue(1);
        assertThat(count("SELECT count(*) FROM public.ledger WHERE order_id = 'crashy'")).isEqualTo(1);
        // 7 entries, each recorded by its own activation, plus the timer's wake-up and the final activation
        assertThat(activations.get()).isGreaterThanOrEqualTo(9);
        assertThat(flows.run(OrdersWorkflow.class, "crashy").orElseThrow().query(Stage.class)).contains(new Stage("DONE"));
    }

    @Test
    void crashAfterEachStepFailsANonDeterministicWorkflow() {
        body.set((flow, order) -> {
            flow.step("first-" + UUID.randomUUID(), () -> 1);
            return new Receipt(order.id(), "x", 0);
        });
        assertThatThrownBy(() -> tester.crashAfterEachStep(OrdersWorkflow.class, "flaky", new Order("flaky", 1)))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("stuck")
            .hasMessageContaining(NonDeterminismException.class.getName());
    }

    // ---------------------------------------------------------------------------------------------
    // Fencing
    // ---------------------------------------------------------------------------------------------

    @Test
    void staleActivationCannotRecordAfterANewerOneTookOver() throws Exception {
        CountDownLatch inStep = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger transacts = new AtomicInteger();
        body.set((flow, order) -> {
            flow.step("slow", () -> {
                inStep.countDown();
                assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                return "done";
            });
            flow.transactVoid("never", conn -> transacts.incrementAndGet());
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "fenced", new Order("fenced", 1));

        CompletableFuture<Integer> stale = CompletableFuture.supplyAsync(() -> ext.tester().step(DRIVER_TOPIC));
        assertThat(inStep.await(10, TimeUnit.SECONDS)).isTrue();
        // Split brain: another node activates the run while this activation is paused inside a step.
        sql("UPDATE varde.flow_run SET activation = activation + 1 WHERE id = '" + run.id() + "'");
        release.countDown();
        assertThat(stale.get(10, TimeUnit.SECONDS)).isEqualTo(1);

        assertThat(journal(run.id())).isEmpty();
        assertThat(transacts).hasValue(0);
        assertThat(run.status()).isEqualTo(RunStatus.RUNNING);
        ext.tester().assertSucceeded(DRIVER_TOPIC, run.id().toString()); // the stale driver task stops quietly
    }

    @Test
    void staleTransactionNeverRunsItsSql() throws Exception {
        CountDownLatch inStep = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger transacts = new AtomicInteger();
        body.set((flow, order) -> {
            flow.run("pause", () -> {});
            inStep.countDown();
            assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
            flow.transactVoid("book", conn -> transacts.incrementAndGet());
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "fenced-tx", new Order("fenced-tx", 1));
        CompletableFuture<Integer> stale = CompletableFuture.supplyAsync(() -> ext.tester().step(DRIVER_TOPIC));
        assertThat(inStep.await(10, TimeUnit.SECONDS)).isTrue();
        // Bump the fence after the preceding step commits and before transactVoid enters its transaction.
        sql("UPDATE varde.flow_run SET activation = activation + 1 WHERE id = '" + run.id() + "'");
        release.countDown();
        stale.get(10, TimeUnit.SECONDS);
        assertThat(transacts).hasValue(0);
    }

    // ---------------------------------------------------------------------------------------------
    // Non-determinism
    // ---------------------------------------------------------------------------------------------

    @Test
    void changedStepMarksTheRunStuckAndARevivedDriverResumesWithFixedCode() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        WorkflowHandler<Order, Receipt> original = (flow, order) -> {
            String charge = flow.step("charge", () -> "ch-" + charges.incrementAndGet());
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), charge, 0);
        };
        body.set(original);
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "drift", new Order("drift", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        body.set((flow, order) -> {
            String charge = flow.step("charge-v2", () -> "never");
            return new Receipt(order.id(), charge, 0);
        });
        tester.advance(Duration.ofHours(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        VardeAdmin.TaskSummary dead = ext.tester().assertDeadLettered(DRIVER_TOPIC, run.id().toString(),
            error -> error.contains("NonDeterminismException") && error.contains("step 'charge'"));
        assertThat(run.outcome()).isEmpty();

        body.set(original);
        assertThat(ext.varde().admin().reviveDeadLetters(dead.taskId())).isEqualTo(1);
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("drift", "ch-1", 0)));
        assertThat(charges).hasValue(1);
    }

    @Test
    void removingRecordedCallsIsDetectedWhenTheWorkflowReturnsEarly() {
        body.set((flow, order) -> {
            flow.step("a", () -> 1);
            flow.sleep(Duration.ofMinutes(1));
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "shrunk", new Order("shrunk", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        body.set((flow, order) -> {
            flow.step("a", () -> 1);
            return new Receipt(order.id(), "x", 0);
        });
        tester.advance(Duration.ofMinutes(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        ext.tester().assertDeadLettered(DRIVER_TOPIC, run.id().toString(),
            error -> error.contains("returned after 1 journal entries, but its journal has 2"));
    }

    @Test
    void swallowedNonDeterminismStillStopsTheRun() {
        body.set((flow, order) -> {
            flow.step("a", () -> 1);
            flow.sleep(Duration.ofMinutes(1));
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "swallow", new Order("swallow", 1));
        tester.drive(run);
        body.set((flow, order) -> {
            try {
                flow.step("b", () -> 1);
            } catch (Exception ignored) {
                // workflow code that hides the error
            }
            flow.step("c", () -> 2);
            return new Receipt(order.id(), "x", 0);
        });
        tester.advance(Duration.ofMinutes(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
    }

    // ---------------------------------------------------------------------------------------------
    // Failures and retries
    // ---------------------------------------------------------------------------------------------

    @Test
    void failingWorkflowRetriesWithoutRedoingStepsThenFails() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        AtomicInteger attempts = new AtomicInteger();
        body.set((flow, order) -> {
            flow.step("charge", () -> charges.incrementAndGet());
            attempts.incrementAndGet();
            throw new IllegalStateException("carrier down");
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "fails", new Order("fails", 1));
        RunOutcome<Receipt> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOfSatisfying(RunOutcome.Failed.class, failed -> {
            assertThat(failed.error().type()).isEqualTo(IllegalStateException.class.getName());
            assertThat(failed.error().message()).isEqualTo("carrier down");
            assertThat(failed.error().stackTrace()).contains("WorkflowIntegrationTest");
        });
        assertThat(attempts).hasValue(3);
        assertThat(charges).hasValue(1);
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        ext.tester().assertSucceeded(DRIVER_TOPIC, run.id().toString());
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(1)))
            .isInstanceOf(FlowFailedException.class)
            .hasMessageContaining("carrier down")
            .satisfies(e -> assertThat(((FlowFailedException) e).outcome()).isEqualTo(outcome));
    }

    @Test
    void progressResetsTheFailedActivationCount() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((flow, order) -> {
            for (int i = 0; i < 4; i++) {
                int step = i;
                // Each step fails twice before succeeding: 8 failed activations overall, never 3 in a row.
                flow.step("s" + step, () -> {
                    if (attempts.incrementAndGet() % 3 != 0) {
                        throw new IllegalStateException("flaky " + step);
                    }
                    return step;
                });
            }
            return new Receipt(order.id(), "ok", 4);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "flaky-steps", new Order("flaky-steps", 1));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("flaky-steps", "ok", 4)));
        assertThat(attempts).hasValue(12);
    }

    @Test
    void deadLetterAtExceptionsFailTheRunAtOnce() {
        AtomicInteger attempts = new AtomicInteger();
        body.set((flow, order) -> {
            attempts.incrementAndGet();
            throw new IllegalArgumentException("invalid order");
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "invalid", new Order("invalid", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.FAILED);
        assertThat(attempts).hasValue(1);
    }

    @Test
    void nestedFlowCallsAreRejected() {
        body.set((flow, order) -> {
            flow.step("outer", flow::now);
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "nested", new Order("nested", 1));
        assertThat(tester.runToEnd(run)).isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
            assertThat(failed.error().message()).contains("made inside a step"));
    }

    @Test
    void rawNonEmptyListFailsFastAsStuck() {
        body.set((flow, order) -> {
            flow.step("parcels", () -> new ArrayList<>(List.of(new Parcel("a"))));
            return new Receipt(order.id(), "x", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "raw", new Order("raw", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        ext.tester().assertDeadLettered(DRIVER_TOPIC, run.id().toString(),
            error -> error.contains("without element type information"));
    }

    // ---------------------------------------------------------------------------------------------
    // Starting runs
    // ---------------------------------------------------------------------------------------------

    @Test
    void foreverUniquenessReturnsTheExistingRun() throws Exception {
        RunHandle<Receipt> first = tester.start(OrdersWorkflow.class, "k", new Order("k", 1));
        RunHandle<Receipt> again = tester.start(OrdersWorkflow.class, "k", new Order("k", 2));
        assertThat(again.created()).isFalse();
        assertThat(again.id()).isEqualTo(first.id());
        tester.runToEnd(first);
        RunHandle<Receipt> after = tester.start(OrdersWorkflow.class, "k", new Order("k", 3));
        assertThat(after.created()).isFalse();
        assertThat(after.id()).isEqualTo(first.id());
        assertThat(count("SELECT count(*) FROM varde.flow_run")).isEqualTo(1);
    }

    @Test
    void whileOpenUniquenessAllowsANewRunOnceTheOldOneFinished() {
        StartOptions whileOpen = StartOptions.builder().keyUniqueness(KeyUniqueness.WHILE_OPEN).build();
        RunHandle<Receipt> first = flows.start(OrdersWorkflow.class, "w", new Order("w", 1), whileOpen);
        assertThat(flows.start(OrdersWorkflow.class, "w", new Order("w", 1), whileOpen).id()).isEqualTo(first.id());
        tester.runToEnd(first);
        RunHandle<Receipt> second = flows.start(OrdersWorkflow.class, "w", new Order("w", 2), whileOpen);
        assertThat(second.created()).isTrue();
        assertThat(second.id()).isNotEqualTo(first.id());
        assertThat(flows.run(OrdersWorkflow.class, "w").orElseThrow().id()).isEqualTo(second.id());
    }

    @Test
    void forDurationUniquenessHoldsTheKeyForTheWindowAfterFinishing() {
        StartOptions window = StartOptions.builder()
            .keyUniqueness(KeyUniqueness.forDuration(Duration.ofHours(1)))
            .build();
        RunHandle<Receipt> first = flows.start(OrdersWorkflow.class, "d", new Order("d", 1), window);
        tester.runToEnd(first);
        assertThat(flows.start(OrdersWorkflow.class, "d", new Order("d", 1), window).id()).isEqualTo(first.id());
        tester.advance(Duration.ofMinutes(61));
        RunHandle<Receipt> second = flows.start(OrdersWorkflow.class, "d", new Order("d", 1), window);
        assertThat(second.created()).isTrue();
    }

    @Test
    void delayedStartWaitsForItsTime() {
        RunHandle<Receipt> run = flows.start(OrdersWorkflow.class, "later", new Order("later", 1),
            StartOptions.builder().delay(Duration.ofMinutes(10)).build());
        assertThat(tester.drive(run)).isEqualTo(RunStatus.RUNNING);
        tester.advance(Duration.ofMinutes(11));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void startOnACallersConnectionCommitsAndRollsBackWithIt() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            VardeFlows.TxClient client = flows.on(conn);
            client.start(OrdersWorkflow.class, "rolled-back", new Order("rolled-back", 1));
            conn.rollback();
            RunHandle<Receipt> kept = client.start(OrdersWorkflow.class, "committed", new Order("committed", 1));
            conn.commit();
            client.afterCommit();
            assertThat(kept.created()).isTrue();
        }
        assertThat(flows.run(OrdersWorkflow.class, "rolled-back")).isEmpty();
        RunHandle<Receipt> run = flows.run(OrdersWorkflow.class, "committed").orElseThrow();
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Completed.class);
        assertThat(flows.run(OrdersWorkflow.class, run.id())).isPresent();
        assertThat(flows.run(OrdersWorkflow.class, UUID.randomUUID())).isEmpty();
    }

    @Test
    void unknownOrMismatchedWorkflowsAreRejected() {
        assertThatThrownBy(() -> flows.start(UnknownWorkflow.class, "k", null))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("not registered");
        assertThatThrownBy(() -> flows.start(MismatchedOrdersWorkflow.class, "k", null))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("registered as");
        assertThatThrownBy(() -> VardeFlows.builder()
            .handler((OrdersWorkflow) (f, o) -> null)
            .handler((OrdersWorkflow) (f, o) -> null)
            .build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("already registered");
    }

    @Test
    void driverTopicIsSingularAndOnlyRegisteredForWorkflows() {
        VardeAdmin.TopicInfo info = ext.varde().admin().topics().stream()
            .filter(t -> t.name().equals("flow.orders"))
            .findFirst()
            .orElseThrow();
        assertThat(info.ordering()).isEqualTo(io.github.khopland.varde.Ordering.SINGULAR);
    }

    // ---------------------------------------------------------------------------------------------
    // Retention pruning
    // ---------------------------------------------------------------------------------------------

    @Test
    void pruneExpiredRunsDeletesExpiredTerminalRunsAndCascadesWhileKeepingActiveAndFreshRuns() throws Exception {
        body.set((flow, order) -> {
            flow.publish(new Stage("RUNNING"));
            flow.step("work", () -> order.id());
            if (order.id().equals("open")) {
                flow.sleep(Duration.ofHours(10));
            }
            return new Receipt(order.id(), "done", 1);
        });

        RunHandle<Receipt> expired = tester.start(ShortLivedWorkflow.class, "expired", new Order("expired", 1));
        expired.signal(new Note("hello"));
        assertThat(tester.runToEnd(expired)).isInstanceOf(RunOutcome.Completed.class);

        tester.advance(Duration.ofHours(1));
        RunHandle<Receipt> fresh = tester.start(ShortLivedWorkflow.class, "fresh", new Order("fresh", 2));
        assertThat(tester.runToEnd(fresh)).isInstanceOf(RunOutcome.Completed.class);

        RunHandle<Receipt> open = tester.start(ShortLivedWorkflow.class, "open", new Order("open", 3));
        assertThat(tester.drive(open)).isEqualTo(RunStatus.WAITING);

        // Now at T+2h10m: 'expired' passed its 2h retention, 'fresh' expires at T+3h, 'open' has no expires_at.
        tester.advance(Duration.ofMinutes(70));
        assertThat(flows.pruneExpiredRuns()).isEqualTo(1);
        assertThat(flows.pruneExpiredRuns()).isZero();

        assertThat(flows.run(ShortLivedWorkflow.class, expired.id())).isEmpty();
        assertThat(count("SELECT count(*) FROM varde.flow_event WHERE run_id = '" + expired.id() + "'")).isZero();
        assertThat(count("SELECT count(*) FROM varde.flow_signal WHERE run_id = '" + expired.id() + "'")).isZero();
        assertThat(count("SELECT count(*) FROM varde.flow_state WHERE run_id = '" + expired.id() + "'")).isZero();

        assertThat(flows.run(ShortLivedWorkflow.class, fresh.id())).isPresent();
        assertThat(flows.run(ShortLivedWorkflow.class, open.id())).isPresent();

        // Advance past 'fresh' retention (T+3h20m) and trigger a new activation to verify opportunistic pruning.
        tester.advance(Duration.ofMinutes(70));
        RunHandle<Receipt> trigger = tester.start(ShortLivedWorkflow.class, "trigger", new Order("trigger", 4));
        assertThat(tester.runToEnd(trigger)).isInstanceOf(RunOutcome.Completed.class);
        assertThat(flows.run(ShortLivedWorkflow.class, fresh.id())).isEmpty();
        assertThat(flows.run(ShortLivedWorkflow.class, open.id())).isPresent();
    }

    // ---------------------------------------------------------------------------------------------
    // Versioning
    // ---------------------------------------------------------------------------------------------

    @Test
    void versionRecordsMaxSupportedAndReplaysRecordedVersionAfterUpgrade() throws Exception {
        body.set((flow, order) -> {
            int v = flow.version("pricing", 1, 1);
            String step = flow.step("price-v1", () -> "v1-" + order.id());
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), step, v);
        });
        RunHandle<Receipt> inFlight = tester.start(OrdersWorkflow.class, "ver-1", new Order("ver-1", 10));
        assertThat(tester.drive(inFlight)).isEqualTo(RunStatus.WAITING);

        // Deploy V2 supporting [1, 2]: in-flight run replays v1, new run records v2.
        body.set((flow, order) -> {
            int v = flow.version("pricing", 1, 2);
            String step = v == 1
                ? flow.step("price-v1", () -> "v1-" + order.id())
                : flow.step("price-v2", () -> "v2-" + order.id());
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), step, v);
        });

        RunHandle<Receipt> fresh = tester.start(OrdersWorkflow.class, "ver-2", new Order("ver-2", 20));
        assertThat(tester.runToEnd(fresh)).isEqualTo(new RunOutcome.Completed<>(new Receipt("ver-2", "v2-ver-2", 2)));

        assertThat(tester.runToEnd(inFlight)).isEqualTo(new RunOutcome.Completed<>(new Receipt("ver-1", "v1-ver-1", 1)));
        assertThat(journal(inFlight.id())).containsExactly("10:pricing", "0:price-v1", "2:sleep");
        assertThat(journal(fresh.id())).containsExactly("10:pricing", "0:price-v2", "2:sleep");
    }

    @Test
    void versionOutsideSupportedRangeMarksRunStuck() {
        body.set((flow, order) -> {
            flow.version("pricing", 1, 1);
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), "v1", 1);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "ver-old", new Order("ver-old", 10));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        // Drop v1 support
        body.set((flow, order) -> {
            flow.version("pricing", 2, 3);
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), "v2", 2);
        });
        tester.advance(Duration.ofHours(2));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        ext.tester().assertDeadLettered(DRIVER_TOPIC, run.id().toString(),
            error -> error.contains("NonDeterminismException") && error.contains("recorded version 1")
                && error.contains("[2, 3]"));
    }

    @Test
    void versionRejectsInvalidArguments() {
        body.set((flow, order) -> {
            flow.version("pricing", 3, 2);
            return new Receipt(order.id(), "never", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "ver-bad", new Order("ver-bad", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.FAILED);
        assertThat(run.outcome()).isPresent().get().isInstanceOfSatisfying(RunOutcome.Failed.class, failed ->
            assertThat(failed.error().message()).contains("minSupported (3) must be <= maxSupported (2)"));
    }

    // ---------------------------------------------------------------------------------------------
    // Cancellation
    // ---------------------------------------------------------------------------------------------

    @Test
    void cancelTransitionsWaitingRunToCancelledAndIsNoOpOnTerminalRuns() {
        body.set((flow, order) -> {
            flow.step("prepare", () -> "ok");
            flow.sleep(Duration.ofHours(24));
            return new Receipt(order.id(), "never", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "cancel-wait", new Order("cancel-wait", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        assertThat(run.cancel("customer withdrew")).isTrue();
        assertThat(tester.drive(run)).isEqualTo(RunStatus.CANCELLED);
        assertThat(run.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(run.outcome()).contains(new RunOutcome.Cancelled<>("customer withdrew"));
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(1)))
            .isInstanceOf(FlowFailedException.class)
            .hasMessageContaining("customer withdrew")
            .satisfies(e -> assertThat(((FlowFailedException) e).outcome())
                .isEqualTo(new RunOutcome.Cancelled<>("customer withdrew")));

        assertThat(run.cancel("too late")).isFalse();
        assertThat(flows.cancel(UUID.randomUUID(), "missing")).isFalse();
    }

    @Test
    void workflowCanObserveCancelRequestedDuringActivation() {
        List<Boolean> observed = new CopyOnWriteArrayList<>();
        AtomicReference<Optional<String>> reason = new AtomicReference<>(Optional.empty());
        body.set((flow, order) -> {
            observed.add(flow.isCancelRequested());
            flow.step("work", () -> {
                flows.cancel(flow.runId(), "mid-flight");
                return "done";
            });
            observed.add(flow.isCancelRequested());
            reason.set(flow.cancelReason());
            flow.sleep(Duration.ofHours(1));
            return new Receipt(order.id(), "never", 0);
        });
        RunHandle<Receipt> run = tester.start(OrdersWorkflow.class, "cancel-coop", new Order("cancel-coop", 1));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.CANCELLED);
        assertThat(observed).containsExactly(false, true);
        assertThat(reason.get()).contains("mid-flight");
        assertThat(run.outcome()).contains(new RunOutcome.Cancelled<>("mid-flight"));
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    /** {@code "<kind>:<name>"} of each journal entry, in order. */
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

    private void sql(String statement) throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(statement);
        }
    }
}
