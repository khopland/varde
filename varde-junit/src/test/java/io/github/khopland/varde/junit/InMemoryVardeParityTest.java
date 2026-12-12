package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.LongFunction;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs one {@code ORDERS -> PAYMENTS -> SHIPMENTS} scenario on Postgres (through {@link VardeExtension}) and on
 * {@link InMemoryVarde}, and checks that both end in the same place: push results, every task's state, claims,
 * failures and error, the lineage, and what the last topic received.
 */
class InMemoryVardeParityTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("parity-orders", String.class);
    private static final TopicRef<String> PAYMENTS = TopicRef.of("parity-payments", String.class);
    private static final TopicRef<String> SHIPMENTS = TopicRef.of("parity-shipments", String.class);
    private static final List<String> IDENTIFIERS =
        List.of("o1", "o2", "o3", "o4", "o5", "o6", "o7", "o8", "c1", "c2", "c3");

    // ORDERS: payload is the customer; pays per customer, filters "skip", fails on "bad"
    static final TopicOptions ORDER_OPTIONS = TopicOptions.builder().batchSize(10).concurrency(1)
        .pollInterval(Duration.ofMillis(20))
        .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(2).withJitter(0))
        .build();
    // PAYMENTS: one per customer at a time; o2's first attempt times out
    static final TopicOptions PAYMENT_OPTIONS = TopicOptions.builder().batchSize(10).concurrency(1)
        .pollInterval(Duration.ofMillis(20)).ordering(Ordering.SINGULAR)
        .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(10), Duration.ofSeconds(10)).attempts(3).withJitter(0))
        .build();
    static final TopicOptions SHIPMENT_OPTIONS = TopicOptions.builder().batchSize(10).concurrency(1)
        .pollInterval(Duration.ofMillis(20)).build();

    /** One run's handlers and what they saw. */
    static final class Scenario {
        final List<String> shipped = new CopyOnWriteArrayList<>();
        final Map<String, Integer> paymentAttempts = new ConcurrentHashMap<>();

        final TaskHandler<String> orders = task -> switch (String.valueOf(task.payload())) {
            case "skip" -> Decision.filtered("nothing to pay");
            case "bad" -> throw new IllegalArgumentException("bad order " + task.identifier());
            default -> {
                task.push(PAYMENTS, String.valueOf(task.payload()), task.identifier());
                yield Decision.success();
            }
        };

        final TaskHandler<String> payments = task -> {
            String order = String.valueOf(task.payload());
            int attempt = paymentAttempts.merge(order, 1, Integer::sum);
            if (order.equals("o2") && attempt == 1) {
                return Decision.retry(new IllegalStateException("gateway timeout"));
            }
            task.coalesce(SHIPMENTS, task.identifier(), order);
            return Decision.success();
        };

        final TaskHandler<String> shipments = task -> {
            shipped.add(task.identifier() + "=" + task.payload());
            return Decision.success();
        };
    }

    /** What a run ended with, with task ids left out (they differ between the two). */
    record Result(List<PushResult.Status> pushes, List<String> tasks, List<String> lineageO1, List<String> lineageO2,
                  List<String> shipped) {}

    static Result run(Varde varde, Scenario scenario, Consumer<TopicRef<?>> drain, LongFunction<List<VardeAdmin.TaskSummary>> lineage) {
        List<PushResult> pushes = new ArrayList<>();
        pushes.add(varde.push(TaskDraft.of(ORDERS, "o1", "c1")));
        pushes.add(varde.push(TaskDraft.of(ORDERS, "o2", "c1")));
        pushes.add(varde.push(TaskDraft.of(ORDERS, "o3", "c2")));
        pushes.add(varde.push(TaskDraft.of(ORDERS, "o4", "skip")));
        pushes.add(varde.push(TaskDraft.of(ORDERS, "o5", "bad")));
        pushes.addAll(varde.pushAll(List.of(
            TaskDraft.builder(ORDERS, "o6").payload("c2").dedupKey("order-6").build(),
            TaskDraft.builder(ORDERS, "o6").payload("c9").dedupKey("order-6").build())));
        pushes.add(varde.push(TaskDraft.builder(ORDERS, "o7").payload("c1").delay(Duration.ofHours(1)).build()));
        pushes.add(varde.push(TaskDraft.builder(ORDERS, "o8").payload("c9").coalesce().build()));
        pushes.add(varde.push(TaskDraft.builder(ORDERS, "o8").payload("c3").coalesce().priority(2).build()));
        assertThat(varde.cancelPending(ORDERS, "o7")).isEqualTo(1);

        drain.accept(ORDERS);
        drain.accept(PAYMENTS);
        drain.accept(SHIPMENTS);

        List<String> tasks = new ArrayList<>();
        for (String identifier : IDENTIFIERS) {
            List<VardeAdmin.TaskSummary> found = new ArrayList<>(varde.admin().searchByIdentifier(identifier, 20));
            found.sort(Comparator.comparingLong(VardeAdmin.TaskSummary::taskId));
            for (VardeAdmin.TaskSummary t : found) {
                tasks.add(describe(t));
            }
        }
        List<String> shipped = new ArrayList<>(scenario.shipped);
        shipped.sort(null);
        return new Result(pushes.stream().map(PushResult::status).toList(), tasks,
            tree(lineage, pushes.get(0).taskId()), tree(lineage, pushes.get(1).taskId()), shipped);
    }

    private static List<String> tree(LongFunction<List<VardeAdmin.TaskSummary>> lineage, long root) {
        return lineage.apply(root).stream().map(t -> t.topic() + "/" + t.identifier() + ":" + t.state()).toList();
    }

    private static String describe(VardeAdmin.TaskSummary t) {
        @Nullable String error = t.lastError();
        return t.topic() + "/" + t.identifier() + " " + t.state() + " claims=" + t.claims() + " failures=" + t.failures()
            + (error != null ? " error=" + error : "");
    }

    private final Scenario postgresScenario = new Scenario();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .topic(ORDERS, ORDER_OPTIONS, postgresScenario.orders)
        .topic(PAYMENTS, PAYMENT_OPTIONS, postgresScenario.payments)
        .topic(SHIPMENTS, SHIPMENT_OPTIONS, postgresScenario.shipments));

    @Test
    void inMemoryEndsWhereVardeOnPostgresEnds() {
        Result postgres = run(ext.varde(), postgresScenario, topic -> ext.tester().drain(topic), ext.tester()::lineage);

        Scenario memoryScenario = new Scenario();
        InMemoryVarde memory = InMemoryVarde.builder()
            .topic(ORDERS, ORDER_OPTIONS, memoryScenario.orders)
            .topic(PAYMENTS, PAYMENT_OPTIONS, memoryScenario.payments)
            .topic(SHIPMENTS, SHIPMENT_OPTIONS, memoryScenario.shipments)
            .build();
        Result inMemory = run(memory, memoryScenario, memory::drain, memory::lineage);

        assertThat(inMemory).isEqualTo(postgres);

        // and the scenario covers what it should
        assertThat(postgres.pushes()).containsExactly(
            PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED,
            PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED,
            PushResult.Status.DEDUPLICATED, PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED,
            PushResult.Status.COALESCED);
        assertThat(postgres.tasks()).contains(
            "parity-orders/o4 filtered claims=1 failures=0 error=nothing to pay",
            "parity-orders/o5 dead_letter claims=2 failures=2 error=java.lang.IllegalArgumentException: bad order o5",
            "parity-orders/o7 cancelled claims=0 failures=0",
            "parity-payments/c1 succeeded claims=2 failures=1");
        // o2's payment retried after o1's, so c1's two shipments coalesced into one carrying o2
        assertThat(postgres.shipped()).containsExactly("c1=o2", "c2=o6", "c3=o8");
        assertThat(postgres.lineageO2()).containsExactly(
            "parity-orders/o2:succeeded", "parity-payments/c1:succeeded", "parity-shipments/c1:succeeded");
    }
}
