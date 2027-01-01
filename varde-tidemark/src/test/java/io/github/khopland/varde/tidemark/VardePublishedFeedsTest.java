package io.github.khopland.varde.tidemark;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardePublishedFeedsTest {

    interface OrderEvents extends PublishedFeed<String> {
        default void shipped(String orderId) {
            append(orderId, "shipped:" + orderId);
        }
    }

    static final TopicRef<String> SHIPPING = TopicRef.of("shipping", String.class);
    static final TopicRef<String> BATCH_SHIPPING = TopicRef.of("batch-shipping", String.class);
    static final TopicRef<String> RAW_HOOK = TopicRef.of("raw-hook", String.class);
    static final TopicRef<String> CURSOR_SHIP = TopicRef.of("cursor-ship", String.class);
    static final TopicRef<String> FOLLOWUP = TopicRef.of("followup", String.class);

    private final AtomicReference<OrderEvents> eventsRef = new AtomicReference<>();
    private final AtomicReference<Throwable> rawHookError = new AtomicReference<>();
    private final List<String> relayedToVarde = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension varde = VardeExtension.create()
        .configure(b -> b
            .topic(SHIPPING, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                OrderEvents events = eventsRef.get();
                if ("multi".equals(task.payload())) {
                    events.appendAll(List.of("a", "b"), v -> task.identifier() + "-" + v);
                } else {
                    events.shipped(task.identifier());
                }
                if (task.identifier().startsWith("fail")) {
                    return Decision.deadLetter("failed");
                }
                return Decision.success();
            })
            .batchTopic(BATCH_SHIPPING, o -> o.retryPolicy(RetryPolicy.none()), tasks -> {
                OrderEvents events = eventsRef.get();
                Map<Long, Decision> decisions = new LinkedHashMap<>();
                for (Task<String> task : tasks) {
                    VardePublishedFeeds.onCommit(task, events).append(task.identifier(), "batch:" + task.payload());
                    decisions.put(task.id(), task.identifier().startsWith("fail")
                        ? Decision.deadLetter("bad")
                        : Decision.success());
                }
                return decisions;
            })
            .topic(RAW_HOOK, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                task.onCommit(conn -> {
                    try {
                        eventsRef.get().append(task.identifier(), "wrong");
                    } catch (IllegalStateException e) {
                        rawHookError.set(e);
                        throw e;
                    }
                });
                return Decision.success();
            })
            .topic(CURSOR_SHIP, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                eventsRef.get().append(task.identifier(), "step-1");
                task.saveCursor("after-step-1");
                return Decision.deadLetter("failed-after-cursor");
            })
            .topic(FOLLOWUP, o -> o.retryPolicy(RetryPolicy.none()), task -> {
                relayedToVarde.add(task.identifier() + "=" + task.payload());
                return Decision.success();
            }));

    @Test
    void topicScopeTransactionBindingStagesEventsAtomicallyWithTaskCompletion() throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
            .transactions(VardePublishedFeeds.transactionBinding(varde.varde()))
            .publish(FeedPublication.of(OrderEvents.class)
                .to("collect", events -> events.forEach(e -> received.add(e.key() + "=" + e.value())))
                .to("to-varde", VardeTidemark.taskSink(varde.varde(), FOLLOWUP)))
            .build();
        OrderEvents orderEvents = published.publisher(OrderEvents.class);
        eventsRef.set(orderEvents);

        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(published)
            .build()) {
            feeds.start();

            // Direct append outside any task commits immediately
            orderEvents.append("direct-0", "direct");

            varde.varde().push(SHIPPING, "ok-1", "x");
            varde.varde().push(SHIPPING, "fail-2", "x");
            varde.varde().push(SHIPPING, "ok-3", "multi");
            varde.tester().drain(SHIPPING);

            feeds.readDue();
            varde.tester().drain(FOLLOWUP);

            assertThat(received).containsExactlyInAnyOrder(
                "direct-0=direct",
                "ok-1=shipped:ok-1",
                "ok-3-a=a",
                "ok-3-b=b"
            );
            // PublishedFeed -> VardeTaskSink relay also ran atomically
            assertThat(relayedToVarde).containsExactlyInAnyOrder(
                "direct-0=direct",
                "ok-1=shipped:ok-1",
                "ok-3-a=a",
                "ok-3-b=b"
            );
        }
    }

    @Test
    void deliversEventExactlyOnceWhenCompletionTransactionRollsBackAndRetries() throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
            .transactions(VardePublishedFeeds.transactionBinding(varde.varde()))
            .publish(FeedPublication.of(OrderEvents.class)
                .to("collect", events -> events.forEach(e -> received.add(e.key() + "=" + e.value()))))
            .build();
        eventsRef.set(published.publisher(OrderEvents.class));

        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(published)
            .build()) {
            feeds.start();

            varde.tester().deliverTwice(SHIPPING);
            varde.varde().push(SHIPPING, "once-1", "x");
            varde.tester().drain(SHIPPING);

            feeds.readDue();
            assertThat(received).containsExactly("once-1=shipped:once-1");
        }
    }

    @Test
    void onCommitBindsExplicitTaskInBatchHandlerWithoutTopicScope() throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
            .publish(FeedPublication.of(OrderEvents.class)
                .to("collect", events -> events.forEach(e -> received.add(e.key() + "=" + e.value()))))
            .build();
        eventsRef.set(published.publisher(OrderEvents.class));

        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(published)
            .build()) {
            feeds.start();

            varde.varde().push(BATCH_SHIPPING, "b-1", "good");
            varde.varde().push(BATCH_SHIPPING, "fail-b-2", "bad");
            varde.varde().push(BATCH_SHIPPING, "b-3", "good2");
            varde.tester().drain(BATCH_SHIPPING);

            feeds.readDue();
            assertThat(received).containsExactlyInAnyOrder("b-1=batch:good", "b-3=batch:good2");
        }
    }

    @Test
    void refusesStagingInsideRawCommitHookWithHelpfulMessage() {
        PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
            .transactions(VardePublishedFeeds.transactionBinding(varde.varde()))
            .publish(FeedPublication.of(OrderEvents.class))
            .build();
        eventsRef.set(published.publisher(OrderEvents.class));

        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(published)
            .build()) {
            feeds.start();

            varde.varde().push(RAW_HOOK, "r-1", "x");
            varde.tester().drain(RAW_HOOK);

            assertThat(rawHookError.get())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("feed.on(conn).append(...)");
            assertThat(published.reader(OrderEvents.class).readForward(0, 10).events()).isEmpty();
        }
    }

    @Test
    void stagedEventCommitsWithSaveCursorEvenIfTaskLaterFails() {
        PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
            .transactions(VardePublishedFeeds.transactionBinding(varde.varde()))
            .publish(FeedPublication.of(OrderEvents.class))
            .build();
        eventsRef.set(published.publisher(OrderEvents.class));

        try (Feeds feeds = Feeds.builder(varde.dataSource())
            .readInBackground(false)
            .extension(published)
            .build()) {
            feeds.start();

            varde.varde().push(CURSOR_SHIP, "cur-1", "x");
            varde.tester().drain(CURSOR_SHIP);

            List<FeedEvent<String>> events = published.reader(OrderEvents.class).readForward(0, 10).events();
            assertThat(events).extracting(FeedEvent::key, FeedEvent::value)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("cur-1", "step-1"));
        }
    }

    @Test
    void transactionBindingIgnoresTasksOwnedByDifferentVardeInstance() {
        try (Varde otherVarde = Varde.builder(varde.dataSource()).producerOnly().build()) {
            otherVarde.start();

            PublishedFeeds published = PublishedFeeds.builder(varde.dataSource())
                .transactions(VardePublishedFeeds.transactionBinding(otherVarde))
                .publish(FeedPublication.of(OrderEvents.class))
                .build();
            eventsRef.set(published.publisher(OrderEvents.class));

            try (Feeds feeds = Feeds.builder(varde.dataSource())
                .readInBackground(false)
                .extension(published)
                .build()) {
                feeds.start();

                // Because SHIPPING runs on `varde`, not `otherVarde`, the binding does NOT stage onto SHIPPING's task,
                // so the append commits immediately even though SHIPPING returns deadLetter.
                varde.varde().push(SHIPPING, "fail-other", "x");
                varde.tester().drain(SHIPPING);

                List<FeedEvent<String>> events = published.reader(OrderEvents.class).readForward(0, 10).events();
                assertThat(events).extracting(FeedEvent::key).containsExactly("fail-other");
            }
        }
    }
}
