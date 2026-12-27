package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies zero-circular-dependency Spring Boot auto-discovery for the Handler-Class SPI:
 * {@link TopicHandler}, {@link BatchTopicHandler},
 * and YAML defaults/overrides across topics.
 */
@SpringBootTest(
    classes = VardeBindingAutoConfigTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.defaults.concurrency=3",
        "varde.defaults.poll-interval=25ms",
        "varde.topics.audit-log.concurrency=1",
        "varde.topics.audit-log.batch-size=4",
    }
)
@VardeTest
@DirtiesContext
class VardeBindingAutoConfigTest {

    @Autowired
    Varde varde;

    @Autowired
    FakeRepo repo;

    @Autowired
    AuditLogHandler auditLogHandler;

    @Autowired
    BatchReportHandler batchReportHandler;

    @Autowired
    VardeTester tester;

    @Test
    void autoDiscoversTopicKeyAndBatchHandlersWithoutCircularDependency() {
        repo.submitOrder("order-100");
        tester.drain(ORDER_HANDLER_TOPIC);
        tester.drain(AUDIT_LOG_HANDLER_TOPIC);

        assertThat(repo.processed()).contains("order-100");
        assertThat(auditLogHandler.events()).contains("order-100:done");

        varde.push(TaskDraft.of(BATCH_REPORT_HANDLER_TOPIC, "r1", "alpha"));
        varde.push(TaskDraft.of(BATCH_REPORT_HANDLER_TOPIC, "r2", "beta"));
        tester.drain(BATCH_REPORT_HANDLER_TOPIC);

        assertThat(batchReportHandler.handled()).contains("alpha", "beta");
    }

    @Test
    void appliesDefaultsAndPerTopicYamlOverrides() {
        VardeEngine engine = (VardeEngine) varde;

        // OrderHandler inherits global varde.defaults.*
        TopicOptions orderOpts = engine.registeredTopicOptions("orders");
        assertThat(orderOpts).isNotNull();
        assertThat(orderOpts.concurrency()).isEqualTo(3);
        assertThat(orderOpts.pollInterval()).isEqualTo(Duration.ofMillis(25));

        // AuditLogHandler overrides concurrency in code (5), then varde.topics.audit-log.* wins (1, batch-size 4)
        TopicOptions auditOpts = engine.registeredTopicOptions("audit-log");
        assertThat(auditOpts).isNotNull();
        assertThat(auditOpts.concurrency()).isEqualTo(1);
        assertThat(auditOpts.batchSize()).isEqualTo(4);
        assertThat(auditOpts.pollInterval()).isEqualTo(Duration.ofMillis(25));

    }

    /** Producer repository depending on {@link Varde} — zero dependency on handler beans. */
    static final class FakeRepo {
        private final Varde varde;
        private final List<String> processed = new CopyOnWriteArrayList<>();

        FakeRepo(Varde varde) {
            this.varde = varde;
        }

        void submitOrder(String orderId) {
            varde.push(TaskDraft.of(ORDER_HANDLER_TOPIC, orderId));
        }

        void markProcessed(String orderId) {
            processed.add(orderId);
        }

        List<String> processed() {
            return processed;
        }
    }

    /** Key-only handler injecting BOTH {@link Varde} and {@link FakeRepo} with zero circular dependency. */
    static final TopicRef<Void> ORDER_HANDLER_TOPIC = TopicRef.keyOnly("orders");
    static final class OrderHandler implements TopicHandler<Void> {
        private final Varde varde;
        private final FakeRepo repo;

        OrderHandler(Varde varde, FakeRepo repo) {
            this.varde = varde;
            this.repo = repo;
        }

        @Override
        public TopicRef<Void> topic() {
            return ORDER_HANDLER_TOPIC;
        }

        @Override
        public Decision handle(Task<Void> task) {
            repo.markProcessed(task.identifier());
            varde.push(AUDIT_LOG_HANDLER_TOPIC, task.identifier(), task.identifier() + ":done");
            return Decision.success();
        }
    }

    static final TopicRef<String> AUDIT_LOG_HANDLER_TOPIC = TopicRef.of("audit-log", String.class);
    static final class AuditLogHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return AUDIT_LOG_HANDLER_TOPIC; }
        private final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void configure(TopicOptions.Builder options) {
            // Overridden to 1 by varde.topics.audit-log.concurrency=1
            options.concurrency(5);
        }

        @Override
        public Decision handle(Task<String> task) {
            events.add(task.payload());
            return Decision.success();
        }

        List<String> events() {
            return events;
        }
    }

    static final TopicRef<String> BATCH_REPORT_HANDLER_TOPIC = TopicRef.of("batch-report", String.class);
    static final class BatchReportHandler implements BatchTopicHandler<String> {
        @Override public TopicRef<String> topic() { return BATCH_REPORT_HANDLER_TOPIC; }
        private final List<String> handled = new CopyOnWriteArrayList<>();

        @Override
        public Map<Long, Decision> handle(List<Task<String>> batch) {
            Map<Long, Decision> decisions = new LinkedHashMap<>(batch.size());
            for (Task<String> task : batch) {
                handled.add(task.payload());
                decisions.put(task.id(), Decision.success());
            }
            return decisions;
        }

        List<String> handled() {
            return handled;
        }
    }

    @SpringBootApplication
    static class TestApp {

        @Bean
        FakeRepo fakeRepo(Varde varde) {
            return new FakeRepo(varde);
        }

        @Bean
        OrderHandler orderHandler(Varde varde, FakeRepo repo) {
            return new OrderHandler(varde, repo);
        }

        @Bean
        AuditLogHandler auditLogHandler() {
            return new AuditLogHandler();
        }

        @Bean
        BatchReportHandler batchReportHandler() {
            return new BatchReportHandler();
        }
    }
}
