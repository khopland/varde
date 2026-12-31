package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.DecodeCheck;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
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

    private Varde newRelease(UnaryOperator<Varde.Builder> how) {
        return node(b -> how.apply(b).topic(TopicRef.of("orders", NewOrder.class), o -> o.succeededRetentionDays(1),
            _ -> Decision.success()));
    }

    @Test
    void aProducerOnlyNodeOfTheNewReleaseChecksTheQueueWithoutRunningAnything() {
        long good;
        long bad;
        long suspended;
        try (Varde old = node(Varde.Builder::producerOnly)) {
            good = old.push(TopicRef.of("orders", OldOrder.class), "a", new OldOrder("5")).taskId();
            bad = old.push(TopicRef.of("orders", OldOrder.class), "b", new OldOrder("lots")).taskId();
            suspended = old.push(TopicRef.of("orders", OldOrder.class), "c", new OldOrder("few")).taskId();
            old.admin().tasks(suspended).suspend("later");
        }
        try (Varde next = newRelease(Varde.Builder::producerOnly)) {
            TaskSelector all = TaskSelector.builder("orders").limit(2).build();
            List<DecodeCheck> page = next.admin().checkDecode(SelectorScope.QUEUE, all);
            assertThat(page).extracting(DecodeCheck::taskId, DecodeCheck::decodes)
                .containsExactly(tuple(good, true), tuple(bad, false));
            assertThat(page.getLast().error()).contains("lots");
            assertThat(next.admin().checkDecode(SelectorScope.QUEUE, all.withAfterTaskId(bad))).singleElement()
                .satisfies(check -> assertThat(check.taskId()).isEqualTo(suspended));
            assertThat(next.admin().count(SelectorScope.QUEUE, all)).isEqualTo(3);

            assertThatThrownBy(() -> next.admin().checkDecode(SelectorScope.QUEUE, TaskSelector.builder("other").limit(1).build()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("has no handler for topic 'other'");
            assertThat(next.admin().tasks(bad).cancel()).isEqualTo(1); // or it would wait for a node that can read it
        }
        try (Varde next = newRelease(b -> b); VardeTester tester = VardeTester.of(next)) {
            tester.drain("orders");
            assertThat(next.admin().checkDecode(SelectorScope.OUTCOME, TaskSelector.builder("orders").limit(10).build()))
                .extracting(DecodeCheck::taskId, DecodeCheck::decodes).containsExactly(tuple(good, true), tuple(bad, false));
        }
    }
}
