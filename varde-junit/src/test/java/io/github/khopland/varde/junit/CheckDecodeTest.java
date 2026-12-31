package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.DecodeCheck;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Whether a new release can read what the old one left in the queue. */
class CheckDecodeTest {

    record OldOrder(String amount) {}

    record NewOrder(int amount) {}

    private static final TopicRef<OldOrder> OLD = TopicRef.of("orders", OldOrder.class);
    private static final TopicRef<NewOrder> NEW = TopicRef.of("orders", NewOrder.class);

    private EmbeddedVardePostgres.TestDatabase db;

    @BeforeEach
    void createDatabase() throws Exception {
        db = EmbeddedVardePostgres.createDatabase();
    }

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    private Varde node(UnaryOperator<Varde.Builder> topics) {
        Varde varde = topics.apply(Varde.builder(db.dataSource()).migrateSchema(false)
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))).build();
        varde.start();
        return varde;
    }

    private static Varde.Builder handled(Varde.Builder builder) {
        return builder.topic(NEW, o -> o.succeededRetentionDays(1).retryPolicy(RetryPolicy.none()), _ -> Decision.success());
    }

    private static TaskSelector orders(int limit) {
        return TaskSelector.builder("orders").limit(limit).build();
    }

    @Test
    void aProgramThatOnlyKnowsTheTopicChecksTheQueueWithoutChangingAnything() throws Exception {
        long good;
        long bad;
        long suspended;
        String options;
        try (Varde old = node(b -> b.producerOnly().topic(OLD, o -> o.retryPolicy(RetryPolicy.standard().attempts(7)), _ -> Decision.success()))) {
            good = old.push(OLD, "a", new OldOrder("5")).taskId();
            bad = old.push(OLD, "b", new OldOrder("lots")).taskId();
            suspended = old.push(OLD, "c", new OldOrder("few")).taskId();
            old.admin().tasks(suspended).suspend("later");
            options = storedOptions();
        }
        try (Varde check = node(b -> b.producerOnly().producerTopic(NEW))) {
            List<DecodeCheck> page = check.admin().checkDecode(SelectorScope.QUEUE, orders(2));
            assertThat(page).extracting(DecodeCheck::taskId, DecodeCheck::decodes).containsExactly(tuple(good, true), tuple(bad, false));
            assertThat(page.getLast().error()).contains("lots");
            assertThat(check.admin().checkDecode(SelectorScope.QUEUE, orders(2).withAfterTaskId(bad)))
                .extracting(DecodeCheck::taskId).containsExactly(suspended);

            assertThatThrownBy(() -> check.admin().checkDecode(SelectorScope.QUEUE, TaskSelector.builder("other").limit(1).build()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("does not know topic 'other'");
            assertThat(check.admin().count(SelectorScope.QUEUE, orders(1))).isEqualTo(3);
        }
        assertThat(storedOptions()).isEqualTo(options);
    }

    @Test
    void finishedTasksCanBeCheckedToo() {
        try (Varde varde = node(CheckDecodeTest::handled); VardeTester tester = VardeTester.of(varde)) {
            long id = varde.push(NEW, "a", new NewOrder(5)).taskId();
            tester.drain(NEW);
            assertThat(varde.admin().checkDecode(SelectorScope.OUTCOME, orders(10)))
                .extracting(DecodeCheck::taskId, DecodeCheck::decodes).containsExactly(tuple(id, true));
        }
    }

    @Test
    void aNodeWithoutACodecSaysSo() {
        TopicRef<NewOrder> topic = TopicRef.of("no-codec", NewOrder.class);
        try (Varde varde = Varde.builder(db.dataSource()).migrateSchema(false).producerOnly().codecs(PayloadCodecs.builtIn())
                .producerTopic(topic).build()) {
            varde.start();
            assertThatThrownBy(() -> varde.admin().checkDecode(SelectorScope.QUEUE, TaskSelector.builder(topic).limit(1).build()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no codec");
        }
    }

    /** Whether or not it runs the handler. Someone who only pushes may know the topic by another type, and refuses nothing. */
    @Test
    void aNodeWithTheHandlerRefusesToReviveWithAPayloadThatTheHandlerCannotRead() {
        long dead;
        try (Varde varde = node(b -> b.topic(NEW, o -> o.retryPolicy(RetryPolicy.none()), _ -> Decision.deadLetter("no")));
             VardeTester tester = VardeTester.of(varde)) {
            dead = varde.push(NEW, "a", new NewOrder(5)).taskId();
            tester.drain(NEW);
        }
        byte[] wrong = "{\"amount\":\"lots\"}".getBytes(StandardCharsets.UTF_8);
        for (UnaryOperator<Varde.Builder> how : List.<UnaryOperator<Varde.Builder>>of(
                b -> b.producerOnly(), b -> b.excludeTopics("orders"))) {
            try (Varde varde = node(b -> how.apply(b).topic(NEW, o -> o.retryPolicy(RetryPolicy.none()), _ -> Decision.success()))) {
                assertThat(varde.admin().checkDecode(SelectorScope.DEAD_LETTER, orders(1))).hasSize(1);
                assertThatThrownBy(() -> varde.admin().reviveWithPayload(dead, "json", wrong))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot read");
            }
        }
        try (Varde varde = node(b -> b.producerOnly().producerTopic(NEW))) {
            assertThat(varde.admin().reviveWithPayload(dead, "json", wrong)).isPresent();
        }
    }

    private String storedOptions() throws SQLException {
        try (Connection conn = db.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT t::text FROM varde.topic t WHERE t.name = 'orders'")) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }
}
