package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** An observer hears how each push ends, and a push that is refused writes nothing. */
class PushScopeTest {

    private HikariDataSource ds;
    private final List<String> heard = new CopyOnWriteArrayList<>();
    private PushInterceptor interceptor = (draft, _) -> draft;
    private @Nullable Transaction current;
    private @Nullable ExtensionStore store;

    private static final class Transaction implements TransactionBinding.ActiveTransaction {
        private final Connection connection;
        private final List<Runnable> onCommit = new ArrayList<>();
        private int released;
        private final List<Consumer<Boolean>> onEnd = new ArrayList<>();

        Transaction(Connection connection) throws Exception {
            this.connection = connection;
            connection.setAutoCommit(false);
        }

        @Override
        public Optional<Connection> connection() {
            return Optional.of(connection);
        }

        @Override
        public void release(Connection released) {
            assertThat(released).isSameAs(connection);
            this.released++;
        }

        @Override
        public void afterCommit(Runnable action) {
            onCommit.add(action);
        }

        @Override
        public void afterCompletion(Consumer<Boolean> action) {
            onEnd.add(action);
        }

        void end(boolean commit) throws Exception {
            if (commit) {
                connection.commit();
                onCommit.forEach(Runnable::run);
            } else {
                connection.rollback();
            }
            onEnd.forEach(action -> action.accept(commit));
            connection.close();
        }
    }

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(4);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Varde.Builder node() {
        VardeObserver observer = new VardeObserver() {
            @Override
            public PushScope openPushScope(String topic) {
                heard.add("open " + topic);
                return new PushScope() {
                    @Override
                    public Map<String, String> systemMeta() {
                        return Map.of("trace", "t1");
                    }

                    @Override
                    public void detachScope() {
                        heard.add("detach");
                    }

                    @Override
                    public void onError(Throwable error) {
                        heard.add("error " + error.getMessage());
                    }

                    @Override
                    public void close() {
                        heard.add("close");
                    }
                };
            }
        };
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "test";
            }

            @Override
            public void onStart(ExtensionContext context) {
                store = ExtensionStore.of(context);
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                return (draft, context) -> interceptor.beforePush(draft, context);
            }
        };
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).observer(observer).extension(extension)
            .maxPayloadBytes(5).transactionBinding(() -> Optional.ofNullable(current))
            .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, null));
    }

    private static TaskDraft<String> draft(String topic, String payload) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, "k", payload);
    }

    private long pushed() throws Exception {
        return TestDb.query(ds, "SELECT count(*) FROM varde.run_queue");
    }

    private List<String> heardNow() {
        List<String> now = List.copyOf(heard);
        heard.clear();
        return now;
    }

    @Test
    void aPushOfItsOwn() throws Exception {
        try (Varde varde = node().processingEnabled(false).build()) {
            varde.start();
            varde.push(draft("mail", "12345"));
            assertThat(heardNow()).containsExactly("open mail", "close");
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE system_meta->>'trace' = 't1'")).isEqualTo(1);

            String tooLong = assertThatThrownBy(() -> varde.push(draft("mail", "123456")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("VRD-E403")
                .hasMessageContaining("6 bytes")
                .hasMessageContaining("5 bytes")
                .actual().getMessage();
            assertThat(heardNow()).containsExactly("open mail", "error " + tooLong, "close");

            assertThatThrownBy(() -> varde.pushAll(List.of(draft("mail", "a"), draft("sms", "b"))))
                .hasMessage("pushAll requires all drafts to target the same topic");
            assertThatThrownBy(() -> varde.push(TaskDraft.ofInternal("mail", TypeRef.of(Thread.class), "k", Thread.currentThread())))
                .isInstanceOf(VardeException.class).hasMessageContaining("VRD-E401")
                .hasMessageContaining("no PayloadCodec registered for")
                .hasMessageContaining("on topic \"mail\"");
            assertThat(varde.pushAll(List.<TaskDraft<String>>of())).isEmpty();
            assertThat(pushed()).isEqualTo(1);
        }
    }

    @Test
    void aPushInATransactionEndsWithIt() throws Exception {
        try (Varde varde = node().processingEnabled(false).build()) {
            varde.start();
            for (boolean commit : List.of(true, false)) {
                Transaction transaction = new Transaction(ds.getConnection());
                current = transaction;
                varde.push(draft("mail", "v"));
                assertThat(heardNow()).containsExactly("open mail", "detach");
                assertThat(transaction.released).isEqualTo(1);
                transaction.end(commit);
                current = null;
                assertThat(heardNow()).isEqualTo(commit ? List.of("close") : List.of("error Push transaction rolled back", "close"));
                assertThat(pushed()).isEqualTo(1);
            }
        }
    }

    @Test
    void aPushOfAnAdmin() throws Exception {
        try (Varde varde = node().processingEnabled(false).build()) {
            varde.start();
            varde.admin().topic("mail").pushRaw(List.of(raw(5)));
            assertThat(heardNow()).containsExactly("open mail", "close");
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE system_meta->>'trace' = 't1'")).isEqualTo(1);
            String adminTooLong = assertThatThrownBy(() -> varde.admin().topic("mail").pushRaw(List.of(raw(6))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("VRD-E403")
                .actual().getMessage();
            assertThat(heardNow()).containsExactly("open mail", "error " + adminTooLong, "close");
        }
    }

    private static ManualTask raw(int bytes) {
        return new ManualTask("k", "text", new byte[bytes], Map.of(), Insertion.APPEND, null, false, null);
    }

    /** In a transaction, that is up to the caller. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aPushWaitsForTheDiskIfItsTopicSaysSo(boolean waits) throws Exception {
        TestDb.update(ds, "CREATE TABLE waits (waits text)");
        TestDb.update(ds, "CREATE FUNCTION waits() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            + "INSERT INTO waits VALUES (current_setting('synchronous_commit')); RETURN NULL; END $$");
        TestDb.update(ds, "CREATE TRIGGER waits AFTER INSERT ON varde.run_queue FOR EACH ROW EXECUTE FUNCTION waits()");
        TestDb.update(ds, "DO $$ BEGIN EXECUTE 'ALTER DATABASE ' || current_database() || ' SET synchronous_commit = on'; END $$");
        ds.getHikariPoolMXBean().softEvictConnections();
        try (Varde varde = node().synchronousCommit(waits).processingEnabled(false).build()) {
            varde.start();
            varde.push(draft("mail", "v"));
            varde.push(draft("mail", "v"));
            assertThat(TestDb.query(ds, "SELECT count(*) FROM waits WHERE waits = '" + (waits ? "on" : "off") + "'")).isEqualTo(2);
            Transaction transaction = new Transaction(ds.getConnection());
            current = transaction;
            varde.push(draft("mail", "v"));
            assertThat(TestDb.show(transaction.connection, "synchronous_commit")).isEqualTo("on");
            transaction.end(true);
        }
    }

    /** Its scope ends once it is prepared, since the extension writes it later and on another thread. */
    @Test
    void aPushOfAnExtension() throws Exception {
        try (Varde varde = node().processingEnabled(false).build()) {
            varde.start();
            ExtensionStore extension = Objects.requireNonNull(store);
            ExtensionStore.Push push = extension.prepare(draft("mail", "v"));
            assertThat(heardNow()).containsExactly("open mail", "close");
            extension.write(List.of(), List.of(push), _ -> "");
            assertThat(heardNow()).isEmpty();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE system_meta->>'trace' = 't1'")).isEqualTo(1);
        }
    }

    @Test
    void aBatch() throws Exception {
        try (Varde varde = node().processingEnabled(false).build()) {
            varde.start();
            List<TaskDraft<String>> drafts = List.of(draft("mail", "a"), draft("sms", "b"), draft("mail", "c"));
            List<PushResult> results = varde.batches().pushAll("b", drafts, draft("done", "d")).results();
            assertThat(heardNow()).containsExactly("open mail", "close", "open sms", "close");
            assertThat(results).extracting(PushResult::taskId).doesNotHaveDuplicates().doesNotContainNull();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = 'sms' "
                + "AND task_id = " + results.get(1).taskId())).as("the results are in the order of the drafts").isEqualTo(1);

            String batchTooLong = assertThatThrownBy(
                () -> varde.batches().pushAll("b", List.of(draft("mail", "a"), draft("sms", "123456")), draft("done", "d")))
                .hasMessageContaining("VRD-E403")
                .hasMessageContaining("maxPayloadBytes")
                .actual().getMessage();
            assertThat(heardNow()).containsExactly("open mail", "close", "open sms", "error " + batchTooLong, "close");

            interceptor = (draft, _) -> draft.batchId() != null ? draft.toBuilder().batch(4711).build() : draft;
            assertThatThrownBy(() -> varde.batches().pushAll("b", drafts, draft("done", "d"))).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("A PushInterceptor changed the batch of a draft on topic 'mail' (expected ")
                .hasMessageContaining(", got 4711)");
            interceptor = (draft, _) -> draft.topicName().equals("done") ? draft.toBuilder().priority(3).build() : draft;
            assertThatThrownBy(() -> varde.batches().pushAll("b", drafts, draft("done", "d"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("An onComplete task takes an identifier, payload and headers only");
            assertThat(pushed()).isEqualTo(3);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_batch")).isEqualTo(1);
        }
    }

    /** What a handler pushes is written when its task is done. */
    @Test
    void aPushFromAHandler() throws Exception {
        List<String> refused = new CopyOnWriteArrayList<>();
        TopicOptions options = TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build();
        try (Varde varde = node().internalTopic(InternalTopic.of("parent", TestDb.STRING, options, task -> {
            task.pushAll(List.<TaskDraft<String>>of());
            try {
                task.push(draft("mail", "123456"));
            } catch (IllegalArgumentException e) {
                refused.add(String.valueOf(e.getMessage()));
            }
            heard.add("refused");
            task.push(draft("mail", "child"));
            heard.add("returns");
            return Decision.success();
        })).build()) {
            varde.start();
            varde.push(draft("parent", "v"));
            TestDb.await(() -> heard.contains("returns") && heard.getLast().equals("close"));
            assertThat(refused).singleElement().asString().contains("VRD-E403", "6 bytes", "5 bytes");
            assertThat(heardNow()).filteredOn(line -> !line.contains("parent")).containsSubsequence("open mail", "detach",
                "error " + refused.getFirst(), "close", "refused", "open mail", "detach", "returns", "close");
            assertThat(pushed()).isEqualTo(1);
        }
    }
}
