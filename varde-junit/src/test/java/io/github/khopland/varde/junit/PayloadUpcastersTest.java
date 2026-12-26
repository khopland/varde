package io.github.khopland.varde.junit;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Payloads of older releases, read as the current type. */
class PayloadUpcastersTest {

    record OrderV1(String customer) {}

    record OrderV2(String customer, String currency) {}

    record Order(String customer, String currency, int cents) {}

    @VardeName("upcast-orders")
    interface OrdersV1 extends TopicSpec<OrderV1> {}

    @VardeName("upcast-orders")
    interface Orders extends TopicSpec<Order> {}

    private static final PayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private static final PayloadUpcasters UPCASTERS = PayloadUpcasters.builder()
        .topic(Orders.class, start -> start
            .from(1, OrderV1.class, old -> new OrderV2(old.customer(), "NOK"))
            .from(2, OrderV2.class, old -> new Order(old.customer(), old.currency(), 0)))
        .build();

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final List<Object> seen = new CopyOnWriteArrayList<>();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    private <T> void release(Class<? extends TopicSpec<T>> topic, PayloadUpcasters upcasters, java.util.function.BiConsumer<Varde, VardeTester> work) {
        TaskHandler<T> body = (Task<T> task) -> {
            seen.add(java.util.Objects.requireNonNull(task.payload()));
            return Decision.success();
        };
        try (Varde varde = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).upcasters(upcasters)
            .handler(TopicHandler.forTopic(topic).handle(body::handle)).build();
             VardeTester tester = VardeTester.of(varde)) {
            tester.setManualProcessing(true);
            varde.start();
            work.accept(varde, tester);
        }
    }

    private static final PayloadUpcasters NONE = PayloadUpcasters.builder().build();

    @Test
    void aTaskOfTheOldReleaseIsReadByTheNewOne() {
        try (Varde old = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).build()) {
            old.push(OrdersV1.class, "o-1", new OrderV1("ada"));
        }
        release(Orders.class, UPCASTERS, (varde, tester) -> {
            varde.push(Orders.class, "o-2", new Order("bo", "EUR", 5));
            assertThat(contentTypes()).containsExactly("json", "json;v=3");
            tester.drain(Orders.class);
        });
        assertThat(seen).containsExactlyInAnyOrder(new Order("ada", "NOK", 0), new Order("bo", "EUR", 5));
    }

    @Test
    void anOldNodeLeavesNewerPayloadsAlone() {
        try (Varde newer = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).upcasters(UPCASTERS).build()) {
            newer.push(Orders.class, "o-1", new Order("ada", "NOK", 1));
        }
        release(OrdersV1.class, NONE, (_, tester) -> tester.step(OrdersV1.class));
        assertThat(seen).isEmpty();
        assertThat(contentTypes()).containsExactly("json;v=3"); // still in the queue
    }

    @Test
    void anOperatorEditsAPayloadOfAnyVersion() {
        release(Orders.class, UPCASTERS, (varde, tester) -> {
            VardeAdmin admin = varde.admin();
            for (String type : List.of("json", "json;v=2", "json;v=3")) {
                admin.topic(Orders.class).pushRaw(new VardeAdmin.ManualTask(type, type,
                    "{\"customer\":\"ada\",\"currency\":\"SEK\",\"cents\":3}".getBytes(StandardCharsets.UTF_8),
                    java.util.Map.of(), Insertion.APPEND, null, false, null));
            }
            tester.drain(Orders.class);
        });
        assertThat(seen).containsExactlyInAnyOrder(
            new Order("ada", "NOK", 0), new Order("ada", "SEK", 0), new Order("ada", "SEK", 3));
    }

    @Test
    void aBundleOfAnOldPayloadIsReplayedAsTheNewType() {
        try (Varde old = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).build()) {
            long id = old.push(OrdersV1.class, "o-1", new OrderV1("ada")).taskId();
            ReproBundle bundle = old.admin().exportRepro(id).orElseThrow();
            VardeRepro.replay(bundle).codecs(UPCASTERS.applyTo(CODECS)).handle(Order.class, task -> {
                seen.add(java.util.Objects.requireNonNull(task.payload()));
                return Decision.success();
            });
        }
        assertThat(seen).containsExactly(new Order("ada", "NOK", 0));
    }

    @Test
    void aBundleShowsAVersionedPayloadAsJson() {
        try (Varde newer = Varde.builder(db.dataSource()).migrateSchema(false).codecs(CODECS).upcasters(UPCASTERS).build()) {
            long id = newer.push(Orders.class, "o-1", new Order("ada", "NOK", 1)).taskId();
            var payload = java.util.Objects.requireNonNull(newer.admin().exportRepro(id).orElseThrow().task().payload());
            assertThat(payload.contentType()).isEqualTo("json;v=3");
            assertThat(payload.json()).isNotNull();
        }
    }

    private List<String> contentTypes() {
        try (var conn = db.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT content_type FROM varde.run_queue ORDER BY task_id")) {
            List<String> types = new java.util.ArrayList<>();
            while (rs.next()) {
                types.add(rs.getString(1));
            }
            return types;
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aTestTaskIsReadAsTheEngineDoes() {
        assertThat(TestTask.upcasted(Orders.class, CODECS, UPCASTERS, 1, "o", new OrderV1("ada")).payload())
            .isEqualTo(new Order("ada", "NOK", 0));
        assertThat(TestTask.decoded(Orders.class, CODECS, UPCASTERS, "o",
            "{\"customer\":\"ada\",\"currency\":\"SEK\"}".getBytes(StandardCharsets.UTF_8), "json;v=2").payload())
            .isEqualTo(new Order("ada", "SEK", 0));
        for (String wrong : List.of("json;v=4", "json;v=0", "json;v=x", "json;v=")) {
            assertThatThrownBy(() -> TestTask.decoded(Orders.class, CODECS, UPCASTERS, "o", "{}".getBytes(StandardCharsets.UTF_8), wrong))
                .as(wrong).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void aTypeHasOneChainOnAllTopicsAndATopicMayHaveItsOwn() {
        PayloadUpcasters both = PayloadUpcasters.builder().addAll(UPCASTERS)
            .type(Order.class, start -> start.from(4, OrderV1.class, old -> new Order(old.customer(), "USD", 9))).build();
        PayloadCodecs codecs = both.applyTo(CODECS);
        TypeRef<Order> type = TypeRef.of(Order.class);
        assertThat(contentType(codecs.codecFor("upcast-orders", type))).isEqualTo("json;v=3");
        assertThat(contentType(codecs.codecFor("elsewhere", type))).isEqualTo("json;v=5");
        assertThat(contentType(codecs.codecFor(type))).isEqualTo("json");
        assertThat(contentType(codecs.codecFor("upcast-orders", TypeRef.of(OrderV1.class)))).isEqualTo("json");
        PayloadCodec<?> later = java.util.Objects.requireNonNull(codecs.codecFor("elsewhere", type));
        assertThatThrownBy(() -> later.decode("{}".getBytes(StandardCharsets.UTF_8), "json"))
            .hasMessageContaining("version 1").hasMessageContaining("4 to 5"); // the step from version 1 is gone
        assertThat(NONE.applyTo(CODECS)).isSameAs(CODECS);
        PayloadCodecs byRef = PayloadUpcasters.builder().topic(TopicRef.of("by-ref", Order.class),
            start -> start.from(1, OrderV1.class, old -> new Order(old.customer(), "NOK", 0))).build().applyTo(CODECS);
        assertThat(contentType(byRef.codecFor("by-ref", type))).isEqualTo("json;v=2");
    }

    private static String contentType(@org.jspecify.annotations.Nullable PayloadCodec<?> codec) {
        return java.util.Objects.requireNonNull(codec).contentType();
    }

    @Test
    void wrongChainsAreRefused() {
        assertThatThrownBy(() -> PayloadUpcasters.builder().type(Order.class, start -> start
            .from(1, OrderV1.class, old -> new OrderV2(old.customer(), "NOK"))
            .from(3, OrderV2.class, old -> new Order(old.customer(), old.currency(), 0))))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must be from version 2");
        assertThatThrownBy(() -> PayloadUpcasters.builder().addAll(UPCASTERS).addAll(UPCASTERS))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("two chains");
        assertThatThrownBy(() -> PayloadUpcasters.builder().type(Order.class, start -> start
            .from(0, OrderV1.class, old -> new Order(old.customer(), "NOK", 0)))).isInstanceOf(IllegalArgumentException.class);
    }
}
