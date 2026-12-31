package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class StartSummaryTest {

    private HikariDataSource ds;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(6);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Varde.Builder node() {
        return Varde.builder(ds).nodeName("shop-1").migrateSchema(false).listenNotifications(false);
    }

    private static InternalTopic<String> topic(String name, TopicOptions.Builder options) {
        return InternalTopic.of(name, TestDb.STRING, options.build(), _ -> Decision.deadLetter(new IllegalStateException("no")));
    }

    @Test
    void saysWhatTheNodeRunsAndHow() throws Exception {
        TopicOptions.Builder mail = TopicOptions.builder().concurrency(16);
        try (VardeEngine varde = (VardeEngine) node()
                .internalTopic(topic("mail", mail))
                .internalTopic(InternalTopic.batch("stock-levels", TestDb.STRING, TopicOptions.builder().concurrency(4).batchSize(10)
                    .ordering(Ordering.SINGULAR).retryPolicy(RetryPolicy.standard().attempts(1)).build(), _ -> Map.of()))
                .internalTopic(topic("web-hooks", TopicOptions.builder().concurrency(2)
                    .retryPolicy(RetryPolicy.standard().giveUpAfter(Duration.ofHours(12)))))
                .internalTopic(topic("elsewhere", TopicOptions.builder()))
                .internalTopic(InternalTopic.producerOnly("invoices", TestDb.STRING, null))
                .excludeTopics(List.of("elsewhere")).build()) {
            varde.start();
            TestDb.seed(ds, "mail", mail.build(), "a", "b");
            TestDb.await(() -> varde.admin().topic("mail").deadLetters(5).size() == 2);
            varde.admin().topic("stock-levels").pause();

            assertThat(new StartSummary(varde).text()).isEqualTo("""
                Varde is running as node %d (shop-1) in schema "varde"
                  mail          FIFO      16 at once       5 attempts        2 dead letters
                  stock-levels  SINGULAR  4 batches of 10  1 attempt         paused
                  web-hooks     FIFO      2 at once        retries for 12 h
                  Left to other nodes by includeTopics and excludeTopics: elsewhere
                  Not handled here: invoices""", varde.lease.id);
        }
    }

    @Test
    void saysEachThingThatHoldsATopicBack() throws Exception {
        TopicOptions.Builder mail = TopicOptions.builder().concurrency(1).retryPolicy(RetryPolicy.standard().forever());
        try (VardeEngine varde = (VardeEngine) node().internalTopic(topic("mail", mail)).build()) {
            varde.start();
            TestDb.seed(ds, "mail", mail.build(), "a");
            TestDb.await(() -> varde.admin().topic("mail").deadLetters(5).size() == 1);
            varde.admin().topic("mail").pause();
            varde.admin().topic("mail").setConcurrency(3);
            TestDb.await(() -> varde.workers.values().stream().allMatch(worker -> worker.concurrency() == 3));
            assertThat(new StartSummary(varde).text()).isEqualTo("Varde is running as node " + varde.lease.id
                + " (shop-1) in schema \"varde\"\n  mail  FIFO  3 at once  retries for ever  paused, 1 dead letter");
        }
    }

    @Test
    void saysWhyANodeRunsNothing() {
        try (VardeEngine varde = (VardeEngine) node().internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, null)).build()) {
            varde.start();
            assertThat(new StartSummary(varde).text()).isEqualTo("Varde is running as node " + varde.lease.id
                + " (shop-1) in schema \"varde\". It has no handlers, so it runs no tasks\n  Not handled here: mail");
        }
        try (VardeEngine varde = (VardeEngine) node().internalTopic(topic("mail", TopicOptions.builder())).producerOnly().build()) {
            varde.start();
            assertThat(new StartSummary(varde).text())
                .isEqualTo("Varde is running in schema \"varde\". It is producer-only: it pushes tasks, and leaves them to nodes that run them");
        }
    }
}
