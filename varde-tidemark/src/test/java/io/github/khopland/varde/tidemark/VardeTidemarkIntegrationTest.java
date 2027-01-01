package io.github.khopland.varde.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeTidemarkIntegrationTest {

    static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);
    static final TopicRef<String> AUDIT = TopicRef.of("audit", String.class);
    static final TopicRef<String> DLQ_ALERTS = TopicRef.of("dlq-alerts", String.class);
    static final TopicRef<Void> PINGS = TopicRef.keyOnly("pings");
    static final TopicRef<String> CHECKOUT = TopicRef.of("checkout", String.class);
    static final SignalRef<String> PAID = SignalRef.of(CHECKOUT, "paid", String.class);
    static final SignalRef<Void> CANCELLED = SignalRef.keyOnly(CHECKOUT, "cancelled");

    private final List<String> processedOrders = new CopyOnWriteArrayList<>();
    private final List<String> processedAudit = new CopyOnWriteArrayList<>();
    private final List<String> processedDlq = new CopyOnWriteArrayList<>();
    private final List<String> processedPings = new CopyOnWriteArrayList<>();
    private final Map<String, String> checkoutResults = new ConcurrentHashMap<>();

    @RegisterExtension
    final VardeExtension varde = VardeExtension.create()
        .configure(b -> b
            .topic(ORDERS, o -> o.ordering(Ordering.SINGULAR).replaceable(true).retryPolicy(RetryPolicy.none()), task -> {
                processedOrders.add(task.identifier() + ":" + task.payload()
                    + (task.headers().isEmpty() ? "" : ":" + task.headers().get("src")));
                return Decision.success();
            })
            .topic(AUDIT, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                processedAudit.add(task.identifier() + ":" + task.payload());
                return Decision.success();
            })
            .topic(DLQ_ALERTS, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                processedDlq.add(task.identifier() + ":" + task.payload());
                return Decision.success();
            })
            .topic(PINGS, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                processedPings.add(task.identifier());
                return Decision.success();
            })
            .topic(CHECKOUT, o -> o.replaceable(true).retryPolicy(RetryPolicy.none()), task -> {
                if (task.signal(PAID) instanceof Signal.Received<String>(var receipt)) {
                    checkoutResults.put(task.identifier(), "paid:" + receipt);
                    return Decision.success();
                }
                if (task.signal(CANCELLED) instanceof Signal.Received<Void>) {
                    checkoutResults.put(task.identifier(), "cancelled");
                    return Decision.success();
                }
                return Decision.waitFor(PAID, Duration.ofMinutes(5));
            }));

    @Test
    void extensionProvidesBatchedFeedTasksAcrossTopicsAndCustomDrafts() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        FeedSpec<String> spec = FeedSpec.named("incoming-orders")
            .from(source)
            .forEach((entry, ctx) -> {
                VardeFeedTasks tasks = ctx.get(VardeFeedTasks.class);
                String id = entry.value();
                tasks.draft(ORDERS, id, "payload-" + id, d -> d.header("src", "feed"));
                tasks.push(AUDIT, id, "seen");
                tasks.push(PINGS, id);
            });

        try (Feeds feeds = feeds(spec)) {
            source.append(List.of("o-1", "o-2", "o-3"));
            feeds.readDue("incoming-orders");

            varde.tester().drain(ORDERS);
            varde.tester().drain(AUDIT);
            varde.tester().drain(PINGS);

            assertThat(processedOrders).containsExactlyInAnyOrder(
                "o-1:payload-o-1:feed", "o-2:payload-o-2:feed", "o-3:payload-o-3:feed");
            assertThat(processedAudit).containsExactlyInAnyOrder("o-1:seen", "o-2:seen", "o-3:seen");
            assertThat(processedPings).containsExactlyInAnyOrder("o-1", "o-2", "o-3");
        }
    }

    @Test
    void feedTasksRespectsCausalOrderAcrossPushReplaceCoalesceAndCancel() throws Exception {
        varde.tester().setManualProcessing(true);
        MemoryFeed<String> source = MemoryFeed.of();
        FeedSpec<String> spec = FeedSpec.named("ordered-ops")
            .from(source)
            .forEachPage((entries, ctx) -> {
                VardeFeedTasks tasks = ctx.get(VardeFeedTasks.class);
                tasks.push(ORDERS, "cancel-me", "v1");
                tasks.cancelPending(ORDERS, "cancel-me");
                tasks.push(ORDERS, "replaced", "old");
                tasks.replace(ORDERS, "replaced", "new");
                tasks.coalesce(ORDERS, "merged", "a");
                tasks.coalesce(ORDERS, "merged", "b", (prev, next) -> prev + "+" + next);
                tasks.pushAll(List.of(TaskDraft.of(AUDIT, "a-1", "x"), TaskDraft.of(AUDIT, "a-2", "y")));
            });

        try (Feeds feeds = feeds(spec)) {
            source.append("trigger");
            feeds.readDue("ordered-ops");

            varde.tester().drain(ORDERS);
            varde.tester().drain(AUDIT);

            assertThat(processedOrders).containsExactlyInAnyOrder("replaced:new", "merged:a+b");
            assertThat(processedAudit).containsExactlyInAnyOrder("a-1:x", "a-2:y");
        }
    }

    @Test
    void feedTasksDropsRolledBackDraftsDuringBisectionAndSupportsDeadLetterHandler() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        FeedSpec<String> spec = FeedSpec.named("bisected-orders")
            .from(source)
            .options(o -> o.poisonPolicy(PoisonPolicy.DEAD_LETTER))
            .onDeadLetter((entry, err, ctx) ->
                ctx.get(VardeFeedTasks.class).push(DLQ_ALERTS, entry.value(), err.getMessage()))
            .forEach((entry, ctx) -> {
                ctx.get(VardeFeedTasks.class).push(ORDERS, entry.value(), "ok");
                if (entry.value().startsWith("bad")) {
                    throw new IllegalArgumentException("bad-order");
                }
            });

        try (Feeds feeds = feeds(spec)) {
            source.append(List.of("o-1", "bad-2", "o-3", "o-4"));
            feeds.readDue("bisected-orders");

            varde.tester().drain(ORDERS);
            varde.tester().drain(DLQ_ALERTS);

            assertThat(processedOrders).containsExactlyInAnyOrder("o-1:ok", "o-3:ok", "o-4:ok");
            assertThat(processedDlq).containsExactly("bad-2:bad-order");
        }
    }

    @Test
    void feedTasksRollsBackCleanlyInDryRunShadowMode() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        FeedSpec<String> spec = FeedSpec.named("shadow-orders")
            .from(source)
            .shadowOf("legacy-orders")
            .dryRunRollback(true)
            .forEach((entry, ctx) -> ctx.get(VardeFeedTasks.class).push(ORDERS, entry.value(), "shadow"));

        try (Feeds feeds = feeds(spec)) {
            source.append(List.of("o-1", "o-2"));
            feeds.readDue("shadow-orders");

            varde.tester().drain(ORDERS);
            assertThat(processedOrders).isEmpty();
        }
    }

    @Test
    void extensionProvidesImmediatePusherReturningPushResults() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        List<Long> taskIds = new CopyOnWriteArrayList<>();
        FeedSpec<String> spec = FeedSpec.named("immediate-pusher")
            .from(source)
            .forEach((entry, ctx) -> {
                Varde.Pusher pusher = ctx.get(Varde.Pusher.class);
                PushResult result = pusher.push(ORDERS, entry.value(), "direct");
                taskIds.add(result.taskId());
            });

        try (Feeds feeds = feeds(spec)) {
            source.append(List.of("o-1", "o-2"));
            feeds.readDue("immediate-pusher");

            varde.tester().drain(ORDERS);
            assertThat(taskIds).hasSize(2).doesNotContainNull();
            assertThat(processedOrders).containsExactlyInAnyOrder("o-1:direct", "o-2:direct");
        }
    }

    @Test
    void taskSinkPushesToTopicWithFallbackKeyAndSupportsSkippingAndFanOut() throws Exception {
        MemoryFeed<String> directSource = MemoryFeed.of();
        FeedSpec<String> directSpec = FeedSpec.named("sink-direct")
            .from(directSource)
            .keyBy(e -> "k-" + e.value())
            .to(VardeTidemark.taskSink(varde.varde(), ORDERS));

        MemoryFeed<String> filteredSource = MemoryFeed.of();
        FeedSpec<String> filteredSpec = FeedSpec.named("sink-filtered")
            .from(filteredSource)
            .to(VardeTidemark.taskSink(varde.varde(), event ->
                event.value().startsWith("skip") ? null : TaskDraft.of(AUDIT, event.value(), "kept")));

        MemoryFeed<String> fanOutSource = MemoryFeed.of();
        FeedSpec<String> fanOutSpec = FeedSpec.named("sink-fanout")
            .from(fanOutSource)
            .to(VardeTidemark.multiTaskSink(varde.varde(), event -> List.of(
                TaskDraft.of(ORDERS, event.value(), "fan"),
                TaskDraft.of(PINGS, event.value())
            )));

        try (Feeds feeds = feeds(directSpec, filteredSpec, fanOutSpec)) {
            directSource.append(List.of("1", "2"));
            filteredSource.append(List.of("skip-1", "keep-1", "skip-2"));
            fanOutSource.append("f-1");

            feeds.readDue();

            varde.tester().drain(ORDERS);
            varde.tester().drain(AUDIT);
            varde.tester().drain(PINGS);

            assertThat(processedOrders).containsExactlyInAnyOrder("k-1:1", "k-2:2", "f-1:fan");
            assertThat(processedAudit).containsExactly("keep-1:kept");
            assertThat(processedPings).containsExactly("f-1");
        }
    }

    @Test
    void taskSinkWithCustomExtractorsAndEmptyPageDoesNotFail() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        FeedSpec<String> spec = FeedSpec.named("sink-extract")
            .from(source)
            .to(VardeTidemark.taskSink(varde.varde(), ORDERS,
                e -> "id-" + e.value(),
                e -> "val-" + e.value()));

        try (Feeds feeds = feeds(spec)) {
            feeds.readDue("sink-extract"); // empty
            source.append("42");
            feeds.pollNow();
            feeds.readDue("sink-extract");

            varde.tester().drain(ORDERS);
            assertThat(processedOrders).containsExactly("id-42:val-42");
        }
    }

    @Test
    void signalSinkWakesWaitingTasksAtomicallyWithFeedCursor() throws Exception {
        varde.varde().push(CHECKOUT, "c-1", "order-1");
        varde.varde().push(CHECKOUT, "c-2", "order-2");
        varde.tester().awaitIdle();
        assertThat(checkoutResults).isEmpty();

        record PaymentEvent(String orderId, String receipt) {}
        MemoryFeed<PaymentEvent> payments = MemoryFeed.of();
        FeedSpec<PaymentEvent> paymentSpec = FeedSpec.named("payments")
            .from(payments)
            .to(VardeTidemark.signalSink(varde.varde(), PAID,
                e -> e.value().orderId(),
                e -> e.value().receipt()));

        MemoryFeed<String> cancellations = MemoryFeed.of();
        FeedSpec<String> cancelSpec = FeedSpec.named("cancellations")
            .from(cancellations)
            .to(VardeTidemark.signalSink(varde.varde(), CANCELLED, FeedEvent::value));

        try (Feeds feeds = feeds(paymentSpec, cancelSpec)) {
            payments.append(List.of(
                new PaymentEvent("", "ignored-blank"),
                new PaymentEvent("c-1", "rcpt-99")
            ));
            cancellations.append("c-2");
            feeds.readDue();

            varde.tester().awaitIdle();
            assertThat(checkoutResults).containsEntry("c-1", "paid:rcpt-99");
            // c-2 is waiting on PAID, not CANCELLED, so CANCELLED is stored until timeout/wakeup:
            varde.tester().advanceClock(Duration.ofMinutes(6));
            varde.tester().drain(CHECKOUT);
            assertThat(checkoutResults).containsEntry("c-2", "cancelled");
        }
    }

    @Test
    void taskSinkFallsBackToEventIdWhenKeyIsNullAndDirectHelpersWorkWithoutExtension() throws Exception {
        MemoryFeed<String> unkeyedSource = MemoryFeed.of();
        FeedSpec<String> unkeyedSpec = FeedSpec.named("sink-unkeyed")
            .from(unkeyedSource)
            .to(VardeTidemark.taskSink(varde.varde(), ORDERS));

        MemoryFeed<String> directSource = MemoryFeed.of();
        FeedSpec<String> directSpec = FeedSpec.named("direct-no-ext")
            .from(directSource)
            .forEachPage((entries, ctx) -> {
                VardeFeedTasks tasks = VardeTidemark.tasks(varde.varde(), ctx);
                for (var entry : entries) {
                    tasks.push(AUDIT, entry.value(), "via-tasks");
                }
                VardeTidemark.pusher(varde.varde(), ctx).push(PINGS, "via-pusher");
            });

        // Build Feeds WITHOUT VardeFeedExtension to exercise direct helpers
        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .spec(unkeyedSpec)
            .spec(directSpec)
            .build()) {
            feeds.start();
            unkeyedSource.append("u-1");
            directSource.append("d-1");
            feeds.readDue();

            varde.tester().drain(ORDERS);
            varde.tester().drain(AUDIT);
            varde.tester().drain(PINGS);

            assertThat(processedOrders).hasSize(1);
            assertThat(processedOrders.getFirst()).endsWith(":u-1");
            assertThat(processedAudit).containsExactly("d-1:via-tasks");
            assertThat(processedPings).containsExactly("via-pusher");
        }
    }

    @Test
    void feedTasksSignalAndSignalSinkWithEventKeyWakeWaitingTasks() throws Exception {
        varde.varde().push(CHECKOUT, "s-1", "o-1");
        varde.varde().push(CHECKOUT, "s-2", "o-2");
        varde.tester().awaitIdle();

        MemoryFeed<String> keyedPayments = MemoryFeed.of();
        FeedSpec<String> keyedSpec = FeedSpec.named("keyed-payments")
            .from(keyedPayments)
            .keyBy(e -> "s-1")
            .to(VardeTidemark.signalSink(varde.varde(), PAID));

        MemoryFeed<String> stagedSignals = MemoryFeed.of();
        FeedSpec<String> stagedSpec = FeedSpec.named("staged-signals")
            .from(stagedSignals)
            .forEach((entry, ctx) -> ctx.get(VardeFeedTasks.class).signal(PAID, entry.value(), "staged-rcpt"));

        try (Feeds feeds = feeds(keyedSpec, stagedSpec)) {
            keyedPayments.append("keyed-rcpt");
            stagedSignals.append("s-2");
            feeds.readDue();

            varde.tester().awaitIdle();
            assertThat(checkoutResults)
                .containsEntry("s-1", "paid:keyed-rcpt")
                .containsEntry("s-2", "paid:staged-rcpt");
        }
    }

    @Test
    void feedTasksValidatesArgumentsEagerly() throws Exception {
        MemoryFeed<String> source = MemoryFeed.of();
        AtomicInteger failures = new AtomicInteger();
        FeedSpec<String> spec = FeedSpec.named("validation")
            .from(source)
            .forEach((entry, ctx) -> {
                VardeFeedTasks tasks = ctx.get(VardeFeedTasks.class);
                assertThatThrownBy(() -> tasks.cancelPending(" ", "id"))
                    .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> tasks.signal(PAID, " ", "v"))
                    .isInstanceOf(IllegalArgumentException.class);
                failures.incrementAndGet();
            });

        try (Feeds feeds = feeds(spec)) {
            source.append("x");
            feeds.readDue("validation");
            assertThat(failures).hasValue(1);
        }
    }

    private Feeds feeds(FeedSpec<?>... specs) {
        Feeds.Builder builder = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(VardeTidemark.extension(varde.varde()));
        for (FeedSpec<?> spec : specs) {
            builder.spec(spec);
        }
        Feeds feeds = builder.build();
        feeds.start();
        return feeds;
    }
}
