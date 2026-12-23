package io.github.khopland.varde.feed;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a poll of an acknowledged feed commits, spends and announces when some of its deliveries fail. */
final class FeedPollerAckTest {

    private static final String LANE = "0";

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.configure(VardeFeeds.builder().build()).handler(new OutHandler()));

    private final FakeQueue queue = new FakeQueue();
    private final List<String> announced = new ArrayList<>();
    private BiConsumer<String, FeedContext> onEntry = (_, _) -> { };
    private FeedStore store;
    private Feed<String> feed;
    private FeedPoller poller;

    @BeforeEach
    void setUp() {
        DataSource ds = ext.dataSource();
        store = new FeedStore(ds, SqlSchema.of(ext.varde().schema()), new Db(() -> Duration.ZERO));
        store.create(List.of(FeedStore.Start.feed("acked", false)));
        feed = new Feed<>("acked", new AckedFeed(), FeedOptions.builder().build());
        Varde watched = watching(ext.varde());
        poller = new FeedPoller(() -> true, () -> false, watched, ds, store, FeedObserver.NOOP);
    }

    /** The engine, noting which pushers announce their tasks. */
    private Varde watching(Varde engine) {
        return (Varde) Proxy.newProxyInstance(Varde.class.getClassLoader(), new Class<?>[] { Varde.class }, (_, method, args) -> {
            Object result = invoke(method, engine, args);
            if (!method.getName().equals("on") || !(args[0] instanceof Connection)) {
                return result;
            }
            List<String> pushed = new ArrayList<>();
            return Proxy.newProxyInstance(Varde.class.getClassLoader(), new Class<?>[] { Varde.Pusher.class }, (_, call, callArgs) -> {
                if (call.getName().equals("pushAll")) {
                    ((List<?>) callArgs[0]).forEach(draft -> pushed.add(((TaskDraft<?>) draft).identifier()));
                } else if (call.getName().equals("afterCommit")) {
                    announced.addAll(pushed);
                }
                return invoke(call, result, callArgs);
            });
        });
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    @SuppressWarnings("unchecked")
    private Decision poll() throws Exception {
        Task<String> task = (Task<String>) Proxy.newProxyInstance(Task.class.getClassLoader(), new Class<?>[] { Task.class },
            (_, method, _) -> switch (method.getName()) {
                case "identifier" -> LANE;
                case "isCancelRequested" -> false;
                case "push" -> null;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return poller.handle(feed, task);
    }

    private int skipsLeft() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT skip_failing FROM " + ext.varde().schema() + ".feed WHERE feed_name = 'acked' AND partition_name = ''")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    private static void push(String entry, FeedContext ctx) {
        ctx.push(OutHandler.class, entry, entry);
        if (entry.startsWith("poison")) {
            throw new IllegalStateException("boom after pushing");
        }
    }

    @Test
    void announcesOnlyWhatCommitted() throws Exception {
        onEntry = FeedPollerAckTest::push;
        store.allowSkips("acked", 1);
        queue.waiting.addAll(List.of("a", "poison", "b"));
        poll();
        assertThat(announced).containsExactly("a", "b");
        assertThat(ext.varde().admin().topic("poller-out").stats().ready()).isEqualTo(2);
        assertThat(queue.settled).containsExactly("reject poison", "ack a", "ack b");
        assertThat(skipsLeft()).isZero();
    }

    @Test
    void aSkipIsNotSpentByAPollThatRollsBack() throws Exception {
        store.allowSkips("acked", 1);
        onEntry = (entry, ctx) -> {
            push(entry, ctx);
            if (entry.equals("b")) {
                // Fences the poll, so it can't commit.
                store.pause("acked", LANE, true, null, null);
            }
        };
        queue.waiting.addAll(List.of("poison", "b"));
        assertThatThrownBy(this::poll).isInstanceOf(FeedChangedException.class);

        assertThat(skipsLeft()).isEqualTo(1);
        assertThat(queue.settled).containsExactly("nack poison", "nack b");
        assertThat(announced).isEmpty();
        assertThat(store.history("acked", 10)).extracting(FeedHistoryEntry::action).doesNotContain("SKIPPED_FAILING");

        store.pause("acked", LANE, false, null, null);
        onEntry = FeedPollerAckTest::push;
        queue.waiting.addAll(List.of("poison", "b"));
        queue.settled.clear();
        poll();
        assertThat(queue.settled).containsExactly("reject poison", "ack b");
        assertThat(skipsLeft()).isZero();
        assertThat(store.history("acked", 10)).extracting(FeedHistoryEntry::action).contains("SKIPPED_FAILING");
    }

    @Test
    void aCommitThatFailsIsNotBlamedOnTheEntry() throws Exception {
        feed = new Feed<>("acked", new AckedFeed(), FeedOptions.builder().poisonPolicy(PoisonPolicy.DEAD_LETTER).build());
        poller = new FeedPoller(() -> true, () -> false, watching(ext.varde()), failingFirstCommit(ext.dataSource()), store, FeedObserver.NOOP);
        onEntry = FeedPollerAckTest::push;
        queue.waiting.add("a");
        poll();
        assertThat(queue.settled).containsExactly("ack a");
        assertThat(store.row("acked", LANE)).extracting(FeedRow::ingested).isEqualTo(1L);
        assertThat(announced).containsExactly("a");
        assertThat(ext.varde().admin().topic("poller-out").stats().ready()).isEqualTo(1);
    }

    private static DataSource failingFirstCommit(DataSource dataSource) {
        AtomicBoolean failed = new AtomicBoolean();
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] { DataSource.class }, (_, method, args) -> {
            Object result = invoke(method, dataSource, args);
            return !(result instanceof Connection conn) ? result
                : Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, (_, call, callArgs) -> {
                    if (call.getName().equals("commit") && failed.compareAndSet(false, true)) {
                        throw new SQLException("the connection is gone");
                    }
                    return invoke(call, conn, callArgs);
                });
        });
    }

    private final class FakeQueue implements AckSource<String, String> {
        private final List<String> waiting = new ArrayList<>();
        private final List<String> settled = new ArrayList<>();

        @Override
        public List<String> partitions() {
            return List.of(LANE);
        }

        @Override
        public List<Delivery<String, String>> receive(String lane, int max) {
            List<Delivery<String, String>> out = waiting.stream().map(entry -> Delivery.of(entry, entry)).toList();
            waiting.clear();
            return out;
        }

        @Override
        public void ack(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("ack " + receipt));
        }

        @Override
        public void nack(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("nack " + receipt));
        }

        @Override
        public void reject(String lane, List<String> receipts) {
            receipts.forEach(receipt -> settled.add("reject " + receipt));
        }
    }

    private final class AckedFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return queue;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            onEntry.accept(entry, ctx);
        }
    }

    @VardeName("poller-out")
    private static final class OutHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }
}
