package io.github.khopland.varde.feed.test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.FeedSink;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.StartAt;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Appending to published feeds and sending them to sinks, in a schema other than the default. */
final class PublishedFeedTest {

    interface OrderEvents extends PublishedFeed<String> {
        default void paid(String order) {
            append(order, "paid");
        }
    }

    interface Unpublished extends PublishedFeed<String> {}

    interface Unfinished extends PublishedFeed<String> {
        void paid(String order);
    }

    /** Records what it is sent, and fails while {@code down}. */
    static final class RecordingSink implements FeedSink<String> {
        final List<FeedEvent<String>> events = new CopyOnWriteArrayList<>();
        final AtomicBoolean down = new AtomicBoolean();

        @Override
        public void send(List<FeedEvent<String>> sent) {
            if (down.get()) {
                throw new IllegalStateException("sink is down");
            }
            events.addAll(sent);
        }

        List<String> values() {
            return events.stream().map(FeedEvent::value).toList();
        }
    }

    private static final String RELAY_A = "order-events-to-a";
    private static final String RELAY_B = "order-events-to-b";
    private static final String RELAY_NEW = "order-events-to-new";

    /** The transaction of the calling thread that the engine joins. */
    private static final ScopedValue<CallersTransaction> TRANSACTION = ScopedValue.newInstance();

    private final RecordingSink a = new RecordingSink();
    private final RecordingSink b = new RecordingSink();
    private final RecordingSink onlyNew = new RecordingSink();
    private final MemoryFeed<String> inbound = MemoryFeed.of();
    private final AtomicReference<TopicHandler<String>> work = new AtomicReference<>(_task -> Decision.success());
    private final AtomicReference<String> feedHandlerError = new AtomicReference<>();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .keeperInterval(Duration.ofMillis(50))
        .publish(FeedPublication.of(OrderEvents.class)
            .to("a", a)
            .to("b", b)
            .to("new", onlyNew, StartAt.LATEST)
            .retention(Duration.ofDays(1)))
        .overrideFeedOptions(RELAY_A, o -> o.pageSize(2))
        .build();
    private final OrderEvents orderEvents = feeds.publisher(OrderEvents.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(v -> {
            feeds.register(new InboundFeed());
            v.schema("orders_q").migrateSchema(true)
                .transactionBinding(() -> TRANSACTION.isBound() ? Optional.of(TRANSACTION.get()) : Optional.empty())
                .defaultTopicOptions(o -> o.concurrency(1).batchSize(1))
                .configure(feeds)
                .handler(new WorkHandler())
                .handler(new BatchHandler());
        });

    @Test
    void taskAppendsOnlyWhenItSucceeds() {
        AtomicBoolean fail = new AtomicBoolean(true);
        work.set(task -> {
            orderEvents.append(task.identifier(), "paid");
            return fail.get() ? Decision.retry(new IllegalStateException("not yet")) : Decision.success();
        });
        ext.varde().push(WorkHandler.class, "order-1", "x");
        try (var _ = ext.tester().claimOnly(WorkHandler.class)) {
            ext.tester().awaitIdle();
        }
        poll(RELAY_A);
        assertThat(a.events).isEmpty();

        fail.set(false);
        ext.tester().drainOnly(WorkHandler.class);
        poll(RELAY_A);
        assertThat(a.events).singleElement().satisfies(event -> {
            assertThat(event.feed()).isEqualTo("order-events");
            assertThat(event.key()).isEqualTo("order-1");
            assertThat(event.value()).isEqualTo("paid");
            assertThat(event.position()).isEqualTo(1);
            assertThat(event.contentType()).isEqualTo("text");
            assertThat(event.encoded()).asString(StandardCharsets.UTF_8).isEqualTo("paid");
        });
    }

    @Test
    void manyEventsAreAppendedTogetherInOrder() {
        List<String> values = IntStream.range(0, 50).mapToObj(i -> "v" + i).toList();
        orderEvents.appendAll(List.of(), value -> value);
        orderEvents.appendAll(values, value -> value.endsWith("7") ? null : "k-" + value);
        work.set(task -> {
            orderEvents.appendAll(List.of("first", "second"), _ -> task.identifier());
            return Decision.success();
        });
        ext.varde().push(WorkHandler.class, "order-1", "x");
        ext.tester().drainOnly(WorkHandler.class);
        poll(RELAY_B);
        assertThat(b.values()).startsWith(values.toArray(String[]::new)).endsWith("first", "second").hasSize(52);
        assertThat(b.events.get(7).key()).isNull();
        assertThat(b.events.get(8).key()).isEqualTo("k-v8");
        assertThat(b.events).extracting(FeedEvent::id).doesNotHaveDuplicates();
        assertThat(b.events.getLast().key()).isEqualTo("order-1");
    }

    @Test
    void batchHandlerAppendsForTheTasksThatSucceed() {
        ext.varde().push(BatchHandler.class, "good", "x");
        ext.varde().push(BatchHandler.class, "bad", "x");
        ext.tester().drainOnly(BatchHandler.class);
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("from good");
    }

    @Test
    void connectionAppenderFollowsTheCallersTransaction() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            orderEvents.on(conn).append(null, "rolled back");
            conn.rollback();
            orderEvents.on(conn).append(null, "committed");
            conn.commit();
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("committed");
    }

    @Test
    void appendJoinsTheCallersTransactionAndReleasesItsConnection() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            CallersTransaction transaction = new CallersTransaction(conn);
            ScopedValue.where(TRANSACTION, transaction).run(() -> orderEvents.append(null, "rolled back"));
            conn.rollback();
            ScopedValue.where(TRANSACTION, transaction).run(() -> orderEvents.append(null, "committed"));
            conn.commit();
            assertThat(transaction.acquired).hasValue(2);
            assertThat(transaction.released).hasValue(2);
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("committed");
    }

    @Test
    void aTaskOfAnotherEngineDoesNotCarryTheEvent() {
        try (Varde other = Varde.builder(ext.dataSource()).build()) {
            work.set(task -> {
                TopicScope.run(other, task, () -> orderEvents.append(null, "at once"));
                orderEvents.append(null, "with the task");
                return Decision.deadLetter(new IllegalStateException("fails"));
            });
            ext.varde().push(WorkHandler.class, "t", "x");
            ext.tester().drainOnly(WorkHandler.class);
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("at once");
    }

    @Test
    void eventsThatCommitOutOfOrderAreNeitherSkippedNorHeldBack() throws Exception {
        try (Connection slow = ext.dataSource().getConnection()) {
            slow.setAutoCommit(false);
            orderEvents.on(slow).append("k", "appended first, committed last");
            orderEvents.append("k", "committed first");
            poll(RELAY_B);
            assertThat(b.values()).containsExactly("committed first");
            slow.commit();
        }
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("committed first", "appended first, committed last");
        assertThat(b.events.get(1).publishedAt()).isAfter(b.events.get(0).publishedAt());
        assertThat(b.events.get(1).appendedAt()).isBefore(b.events.get(0).appendedAt());
    }

    @Test
    void concurrentAppendersAndReadersLoseAndRepeatNothing() throws Exception {
        int writers = 8;
        int each = 40;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> writing = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                String key = "k" + w;
                writing.add(pool.submit(() -> {
                    for (int i = 0; i < each; i++) {
                        try (Connection conn = ext.dataSource().getConnection()) {
                            conn.setAutoCommit(false);
                            orderEvents.on(conn).append(key, key + ":" + i);
                            Thread.sleep(ThreadLocalRandom.current().nextInt(4));
                            conn.commit();
                        }
                    }
                    return null;
                }));
            }
            AtomicBoolean written = new AtomicBoolean();
            Future<?> serving = pool.submit(() -> {
                while (!written.get()) {
                    feeds.sink(OrderEvents.class, "b").partition(FeedSource.SINGLE).peek(Position.BEGINNING, 10); // numbers events as well
                }
            });
            while (writing.stream().anyMatch(f -> !f.isDone())) {
                poll(RELAY_B);
            }
            written.set(true);
            for (Future<?> f : writing) {
                f.get();
            }
            serving.get();
        }
        poll(RELAY_B);
        assertThat(b.events).extracting(FeedEvent::position)
            .containsExactlyElementsOf(LongStream.rangeClosed(1, writers * each).boxed().toList());
        assertThat(b.events).extracting(FeedEvent::id).doesNotHaveDuplicates();
        assertThat(b.events).extracting(FeedEvent::publishedAt).isSorted().doesNotHaveDuplicates();
        for (int w = 0; w < writers; w++) {
            String key = "k" + w;
            assertThat(b.events).filteredOn(e -> key.equals(e.key())).extracting(FeedEvent::value)
                .containsExactlyElementsOf(IntStream.range(0, each).mapToObj(i -> key + ":" + i).toList());
        }
    }

    @Test
    void aSinkThatIsDownHoldsBackNobodyAndCatchesUp() throws Exception {
        a.down.set(true);
        for (int i = 1; i <= 5; i++) {
            orderEvents.append(null, "e" + i);
        }
        pollUntil(RELAY_A, () -> errorOf("a") != null);
        poll(RELAY_B);
        assertThat(b.values()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(a.events).isEmpty();
        PartitionStatus failing = feeds.sink(OrderEvents.class, "a").status().partitions().getFirst();
        assertThat(failing.lastError()).contains("sink is down");
        assertThat(failing.lag()).isEqualTo(5);

        a.down.set(false);
        pollUntil(RELAY_A, () -> a.events.size() >= 5 && errorOf("a") == null); // pages of 2
        assertThat(a.values()).containsExactly("e1", "e2", "e3", "e4", "e5");
        assertThat(a.events).extracting(FeedEvent::id).isEqualTo(b.events.stream().map(FeedEvent::id).toList());
        assertThat(feeds.sink(OrderEvents.class, "a").status().partitions().getFirst().lag()).isZero();
    }

    @Test
    void sinksCanStartAtTheLatestEventAndBeReplayed() {
        // Another node appended these before this one first started the sink
        orderEvents.append(null, "old");
        feeds.sink(OrderEvents.class, "new").reset();
        orderEvents.append(null, "fresh");
        poll(RELAY_NEW);
        assertThat(onlyNew.values()).containsExactly("fresh");

        feeds.sink(OrderEvents.class, "new").partition(FeedSource.SINGLE).replay(Position.cursor("0"), Position.cursor("1"));
        poll(RELAY_NEW);
        assertThat(onlyNew.values()).containsExactly("fresh", "old");
    }

    @Test
    void retentionDeletesOldEventsAndASinkBehindItStopsWithAnError() throws Exception {
        orderEvents.append(null, "e1");
        orderEvents.append(null, "e2");
        poll(RELAY_B);
        ext.tester().advanceClock(Duration.ofHours(25));
        awaitTrimmed(2);
        orderEvents.append(null, "e3");

        poll(RELAY_B);
        assertThat(b.values()).containsExactly("e1", "e2", "e3");
        pollUntil(RELAY_A, () -> errorOf("a") != null);
        assertThat(a.events).isEmpty();
        assertThat(errorOf("a"))
            .contains("Events 1 to 2 of published feed 'order-events' were deleted by its retention");
        assertThatThrownBy(() -> feeds.sink(OrderEvents.class, "b").partition(FeedSource.SINGLE).replay(Position.cursor("0"), Position.cursor("3")))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("oldest cursor left is 2");

        feeds.sink(OrderEvents.class, "a").partition(FeedSource.SINGLE).seek(Position.BEGINNING);
        pollUntil(RELAY_A, () -> !a.events.isEmpty());
        assertThat(a.values()).containsExactly("e3");
    }

    @Test
    void theInterfaceCanHaveMethodsOfItsOwn() {
        orderEvents.paid("order-1");
        poll(RELAY_B);
        assertThat(b.events).extracting(FeedEvent::key).containsExactly("order-1");
        assertThat(b.values()).containsExactly("paid");
        assertThat(orderEvents).hasToString("PublishedFeed[order-events]").isEqualTo(orderEvents)
            .isNotEqualTo(feeds.publisher(OrderEvents.class)).hasSameHashCodeAs(orderEvents);

        List<String> collected = new ArrayList<>();
        OrderEvents inATest = (key, event) -> collected.add(key + " " + event);
        inATest.paid("order-2");
        inATest.on(null).append("order-3", "shipped");
        assertThat(collected).containsExactly("order-2 paid", "order-3 shipped");

        assertThatThrownBy(() -> feeds.publisher(Unfinished.class))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("give paid(...) a body");
    }

    @Test
    void aFeedThatIsAppendedToButNotPublishedFailsTheStart() {
        VardeFeeds incomplete = VardeFeeds.builder().build();
        incomplete.publisher(Unpublished.class); // the publication may still be registered
        try (Varde varde = Varde.builder(ext.dataSource()).configure(incomplete).build()) {
            assertThatThrownBy(varde::start).hasStackTraceContaining("add a FeedPublication of Unpublished");
        }
    }

    @Test
    void appendRefusesWhereTheEventWouldBeLostOrRepeated() {
        AtomicReference<String> hookError = new AtomicReference<>();
        work.set(task -> {
            task.onCommit(conn -> {
                try {
                    orderEvents.append(null, "lost");
                } catch (IllegalStateException e) {
                    hookError.set(e.getMessage());
                }
                orderEvents.on(conn).append(null, "from hook");
            });
            return Decision.success();
        });
        ext.varde().push(WorkHandler.class, "t", "x");
        ext.tester().drainOnly(WorkHandler.class);
        assertThat(hookError.get()).contains("onCommit hook").contains("on(connection).append");

        inbound.append(List.of("in"));
        poll("inbound");
        assertThat(feedHandlerError.get()).contains("FeedHandler").contains("on(connection).append");

        poll(RELAY_B);
        assertThat(b.values()).containsExactly("from hook", "from feed handler");
    }

    @Test
    void misuseIsExplained() {
        assertThatThrownBy(() -> feeds.publisher(Unpublished.class))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("'unpublished' isn't published by this application")
            .hasMessageContaining("[order-events]");
        assertThatThrownBy(() -> orderEvents.append("a\0b", "x"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("NUL");
        assertThatThrownBy(() -> feeds.sink(OrderEvents.class, "a").inject(List.of()))
            .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> FeedPublication.of(OrderEvents.class).to("a", a).to("a", b))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("already goes to 'a'");
        assertThatThrownBy(() -> FeedPublication.of(OrderEvents.class).to("No Spaces", a))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeFeeds.builder()
            .publish(FeedPublication.of(OrderEvents.class))
            .publish(FeedPublication.of(OrderEvents.class))
            .build()).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate published feed");
    }

    /** Waits until the keeper has deleted the events up to {@code position}. */
    private void awaitTrimmed(long position) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                feeds.sink(OrderEvents.class, "b").partition(FeedSource.SINGLE).peek(Position.cursor(Long.toString(position - 1)), 1);
            } catch (VardeException deleted) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Events up to " + position + " were not deleted");
    }

    private void poll(String feed) {
        feeds.feed(feed).pollNow(); // rather than at its next scheduled poll
        try (var _ = ext.tester().claimOnly("feed." + feed)) {
            ext.tester().awaitIdle();
        }
    }

    /**
     * For a sink that fails, which {@link #poll} may wait for in vain: an append can queue a second poll behind
     * the one backing off, and that one is ready but not run until the first succeeds.
     */
    private void pollUntil(String feed, BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        try (var _ = ext.tester().claimOnly("feed." + feed)) {
            while (!done.getAsBoolean()) {
                assertThat(System.nanoTime()).as("polled %s for 10 s", feed).isLessThan(deadline);
                feeds.feed(feed).pollNow();
                Thread.sleep(20);
            }
        }
    }

    private @Nullable String errorOf(String sink) {
        return feeds.sink(OrderEvents.class, sink).status().partitions().getFirst().lastError();
    }

    /** Counts how often its connection is borrowed and given back. */
    private static final class CallersTransaction implements TransactionBinding.ActiveTransaction {
        private final Connection connection;
        private final AtomicInteger acquired = new AtomicInteger();
        private final AtomicInteger released = new AtomicInteger();

        CallersTransaction(Connection connection) {
            this.connection = connection;
        }

        @Override
        public Optional<Connection> connection() {
            acquired.incrementAndGet();
            return Optional.of(connection);
        }

        @Override
        public void release(Connection connection) {
            released.incrementAndGet();
        }

        @Override
        public void afterCommit(Runnable action) {}
    }

    final class WorkHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) throws Exception {
            return work.get().handle(task);
        }
    }

    final class BatchHandler implements BatchTopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.batchSize(10);
        }

        @Override
        public Map<Long, Decision> handle(List<Task<String>> tasks) {
            Map<Long, Decision> decisions = new HashMap<>();
            for (Task<String> task : tasks) {
                orderEvents.from(task).append(task.identifier(), "from " + task.identifier());
                decisions.put(task.id(), task.identifier().equals("good")
                    ? Decision.success() : Decision.deadLetter(new IllegalStateException("bad")));
            }
            return decisions;
        }
    }

    final class InboundFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return inbound;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            try {
                orderEvents.append(null, "not atomic");
            } catch (IllegalStateException e) {
                feedHandlerError.set(e.getMessage());
            }
            orderEvents.on(ctx.connection()).append(null, "from feed handler");
        }
    }
}
