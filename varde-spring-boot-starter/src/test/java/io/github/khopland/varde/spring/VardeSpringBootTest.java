package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.pipeline.Pipeline;
import io.github.khopland.varde.pipeline.PipelineHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
    classes = VardeSpringBootTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s"
    }
)
@DirtiesContext
class VardeSpringBootTest {

    record Invoice(String customerId, int year) {}
    record CustomPayload(String value) {}

    static final String CUSTOM = "custom-codec";

    static final List<Invoice> PROCESSED = new CopyOnWriteArrayList<>();
    static final List<CustomPayload> PROCESSED_CUSTOM = new CopyOnWriteArrayList<>();
    static final List<String> CAPTURED_TRACEPARENTS = new CopyOnWriteArrayList<>();
    static final List<Map<String, String>> HANDLER_HEADERS = new CopyOnWriteArrayList<>();
    static final List<String> EXTENSION_ORDER = new CopyOnWriteArrayList<>();
    static final List<String> FLUSHED_INVOICES = new CopyOnWriteArrayList<>();

    interface InvoiceAudit {
        void record(String customerId);
    }

    static final TopicRef<Invoice> INVOICE_HANDLER_TOPIC = TopicRef.of("invoices", Invoice.class);
    static class InvoiceHandler implements TopicHandler<Invoice> {
        @Override public TopicRef<Invoice> topic() { return INVOICE_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(30));
        }

        @Override
        public Decision handle(Task<Invoice> task) {
            HANDLER_HEADERS.add(task.headers());
            PROCESSED.add(task.payload());
            task.context(InvoiceAudit.class).record(task.payload().customerId());
            return Decision.success();
        }
    }

    static final List<String> PIPELINED = new CopyOnWriteArrayList<>();
    static final List<String> ALERTS = new CopyOnWriteArrayList<>();
    static final List<String> GROUPED_SINGLE = new CopyOnWriteArrayList<>();
    static final List<String> GROUPED_KEY = new CopyOnWriteArrayList<>();
    static final List<String> GROUPED_BATCH = new CopyOnWriteArrayList<>();

    static final TopicRef<String> ALERTS_TOPIC = TopicRef.of("alerts", String.class);
    static final TopicRef<String> GROUPED_SINGLE_TOPIC = TopicRef.of("grouped-single", String.class);
    static final TopicRef<Void> GROUPED_KEY_TOPIC = TopicRef.keyOnly("grouped-key");
    static final TopicRef<String> GROUPED_BATCH_TOPIC = TopicRef.of("grouped-batch", String.class);

    static final TopicRef<String> REMINDERS_TOPIC = TopicRef.of("reminders", String.class);

    @Component
    static class RemindersHandler implements PipelineHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return REMINDERS_TOPIC;
        }

        @Override
        public Pipeline<String> pipeline(Pipeline.Builder<String> steps) {
            return steps
                .withEach("record", (task, _) -> {
                    PIPELINED.add(task.payload() + "!");
                    return Decision.success();
                })
                .build();
        }
    }

    static final TopicRef<CustomPayload> CUSTOM_CODEC_HANDLER_TOPIC = TopicRef.of(CUSTOM, CustomPayload.class);
    static class CustomCodecHandler implements TopicHandler<CustomPayload> {
        @Override public TopicRef<CustomPayload> topic() { return CUSTOM_CODEC_HANDLER_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(30));
        }

        @Override
        public Decision handle(Task<CustomPayload> task) {
            PROCESSED_CUSTOM.add(task.payload());
            return Decision.success();
        }
    }

    @Autowired
    Varde varde;

    @Autowired
    DataSource dataSource;

    @Autowired
    MeterRegistry meterRegistry;

    @Autowired
    VardeHealthIndicator healthIndicator;

    @Autowired
    InvoiceService invoiceService;

    @Test
    void transactionalPushRollsBackOnExceptionAndCommitsOnSuccessWithMetricsAndTracing() throws Exception {
        assertThat(varde.isHealthy()).isTrue();
        assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);

        assertThatThrownBy(() -> invoiceService.submitAndFail("12345678901", 2026))
            .isInstanceOf(IllegalStateException.class);

        // Rolled back: nothing was enqueued or processed
        Thread.sleep(100);
        assertThat(PROCESSED).isEmpty();

        // Committed: enqueued in same tx and woken after commit
        invoiceService.submit("12345678901", 2026);
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            var handledCounter = meterRegistry.find("varde.tasks.handled")
                .tag("topic", "invoices").tag("outcome", "succeeded").counter();
            var durationTimer = meterRegistry.find("varde.task.duration")
                .tag("topic", "invoices").tag("outcome", "succeeded").timer();
            if (!PROCESSED.isEmpty()
                && handledCounter != null && handledCounter.count() >= 1.0
                && durationTimer != null && durationTimer.count() >= 1L) {
                break;
            }
            Thread.sleep(20);
        }
        assertThat(PROCESSED).containsExactly(new Invoice("12345678901", 2026));
        assertThat(FLUSHED_INVOICES).containsExactly("12345678901");

        // Trace context propagated through system_meta while user headers stayed pure
        assertThat(CAPTURED_TRACEPARENTS).contains("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        assertThat(HANDLER_HEADERS).allSatisfy(h -> assertThat(h).doesNotContainKey("traceparent"));

        // Micrometer counters & timers populated automatically
        assertThat(meterRegistry.get("varde.tasks.pushed").tag("topic", "invoices").counter().count())
            .isGreaterThanOrEqualTo(1.0);
        assertThat(meterRegistry.get("varde.tasks.handled").tag("topic", "invoices").tag("outcome", "succeeded").counter().count())
            .isGreaterThanOrEqualTo(1.0);
        assertThat(meterRegistry.get("varde.task.duration").tag("topic", "invoices").tag("outcome", "succeeded").timer().count())
            .isGreaterThanOrEqualTo(1L);
    }

    @Test
    void pipelineHandlerBeansAreDiscovered() throws Exception {
        varde.push(REMINDERS_TOPIC, "r-1", "hello");
        varde.push(ALERTS_TOPIC, "a-1", "ping");
        varde.push(GROUPED_SINGLE_TOPIC, "gs-1", "one");
        varde.push(GROUPED_KEY_TOPIC, "gk-1");
        varde.push(GROUPED_BATCH_TOPIC, "gb-1", "batch-one");
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline && (PIPELINED.isEmpty() || ALERTS.isEmpty()
            || GROUPED_SINGLE.isEmpty() || GROUPED_KEY.isEmpty() || GROUPED_BATCH.isEmpty()
            || meterRegistry.find("varde.pipeline.step.duration")
                .tag("topic", "reminders").tag("step", "record").tag("outcome", "ok").timer() == null)) {
            Thread.sleep(20);
        }
        assertThat(PIPELINED).containsExactly("hello!");
        assertThat(ALERTS).containsExactly("ping!");
        assertThat(GROUPED_SINGLE).containsExactly("one");
        assertThat(GROUPED_KEY).containsExactly("gk-1");
        assertThat(GROUPED_BATCH).containsExactly("batch-one");
        assertThat(meterRegistry.get("varde.pipeline.step.duration")
            .tag("topic", "reminders").tag("step", "record").tag("outcome", "ok").timer().count())
            .isGreaterThanOrEqualTo(1L);
    }

    @Test
    void multiplePayloadCodecsBeansAllRegisterWithoutDroppingJackson() throws Exception {
        varde.push(TaskDraft.of(CUSTOM_CODEC_HANDLER_TOPIC, "c-1", new CustomPayload("hello")));
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && (PROCESSED_CUSTOM.isEmpty() || EXTENSION_ORDER.size() < 4)) {
            Thread.sleep(20);
        }
        assertThat(PROCESSED_CUSTOM).containsExactly(new CustomPayload("hello"));
        assertThat(EXTENSION_ORDER).containsExactly("first:before", "second:before", "second:after", "first:after");
        assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(healthIndicator.health().getDetails())
            .containsEntry("extensions", Map.of("first-ext", Map.of("custom-codec", "READY")));
    }

    @Test
    void healthIndicatorReportsDegradedOnTopicConfigDrift() throws Exception {
        assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);

        // Simulate a rolling deploy where another node changed the invoices topic ordering in DB
        try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
            st.execute("UPDATE varde.topic SET settings = settings || '{\"ordering\": \"SINGULAR\"}' WHERE name = 'invoices'");
        }
        try {
            var health = healthIndicator.health();
            assertThat(health.getStatus()).isEqualTo(Status.UP);
            assertThat(health.getDetails()).containsEntry("degraded", true);
            assertThat(health.getDetails()).containsKey("topicConfigDrifts");
        } finally {
            try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
                st.execute("UPDATE varde.topic SET settings = settings || '{\"ordering\": \"FIFO\"}' WHERE name = 'invoices'");
            }
        }
        assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @SpringBootApplication
    @Import({InvoiceService.class, VardeSpringBootTest.RemindersHandler.class})
    static class TestApp {
        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase testDatabase() {
            return EmbeddedVardePostgres.createDatabase();
        }

        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase testDatabase) {
            return testDatabase.dataSource();
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        VardeObserver tracePropagator() {
            return new VardeObserver() {
                @Override
                public PushScope openPushScope(String topic) {
                    return PushScope.of(Map.of("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"));
                }

                @Override
                public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                    String tp = systemMeta.get("traceparent");
                    if (tp != null) {
                        CAPTURED_TRACEPARENTS.add(tp);
                    }
                    return Scope.NOOP;
                }
            };
        }

        @Bean
        PayloadCodecs customCodec() {
            return type -> type.type() == CustomPayload.class ? new PayloadCodec<CustomPayload>() {
                @Override
                public String contentType() {
                    return "custom";
                }

                @Override
                public byte[] encode(CustomPayload payload) {
                    return payload.value().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                }

                @Override
                public CustomPayload decode(byte[] bytes) {
                    return new CustomPayload(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
                }
            } : null;
        }

        @Bean
        @Order(1)
        TopicExtension firstExtension() {
            return new TopicExtension() {
                @Override
                public String name() {
                    return "first-ext";
                }

                @Override
                public boolean appliesTo(String topic, TopicOptions options) {
                    return CUSTOM.equals(topic);
                }

                @Override
                public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                    return (task, next) -> {
                        EXTENSION_ORDER.add("first:before");
                        Decision d = next.proceed();
                        EXTENSION_ORDER.add("first:after");
                        return d;
                    };
                }

                @Override
                public Map<String, String> diagnostics() {
                    return Map.of(CUSTOM, "READY");
                }
            };
        }

        @Bean
        @Order(2)
        TopicExtension secondExtension() {
            return new TopicExtension() {
                @Override
                public String name() {
                    return "second-ext";
                }

                @Override
                public boolean appliesTo(String topic, TopicOptions options) {
                    return CUSTOM.equals(topic);
                }

                @Override
                public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                    return (task, next) -> {
                        EXTENSION_ORDER.add("second:before");
                        Decision d = next.proceed();
                        EXTENSION_ORDER.add("second:after");
                        return d;
                    };
                }
            };
        }

        @Bean
        ClaimContextRegistration<?> invoiceAuditContext() {
            final class Ctx implements InvoiceAudit, ClaimContext {
                private final List<String> staged = new CopyOnWriteArrayList<>();

                @Override
                public void record(String customerId) {
                    staged.add(customerId);
                }

                @Override
                public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                    if (!ClaimContext.succeeded(tasks, decisions).isEmpty()) {
                        FLUSHED_INVOICES.addAll(staged);
                    }
                    return Map.of();
                }
            }
            return ClaimContextRegistration.<Ctx>builder("invoice-audit", (topic, tasks) -> new Ctx())
                .bind(InvoiceAudit.class)
                .topics(INVOICE_HANDLER_TOPIC)
                .build();
        }

        @Bean
        InvoiceHandler invoiceHandler() {
            return new InvoiceHandler();
        }

        @Bean
        CustomCodecHandler customCodecHandler() {
            return new CustomCodecHandler();
        }

        @Bean
        PipelineHandler<String> alertsPipeline() {
            return Pipeline.forTopic(ALERTS_TOPIC)
                .configure(opts -> opts.pollInterval(Duration.ofMillis(30)))
                .doEach((task, _) -> ALERTS.add(task.payload() + "!"))
                .build();
        }

        @Bean
        VardeConfigurer groupedHandlers() {
            return builder -> builder
                .topic(GROUPED_SINGLE_TOPIC, opts -> opts.pollInterval(Duration.ofMillis(30)), task -> {
                    GROUPED_SINGLE.add(task.payload());
                    return Decision.success();
                })
                .topic(GROUPED_KEY_TOPIC, opts -> opts.pollInterval(Duration.ofMillis(30)), task -> {
                    GROUPED_KEY.add(task.identifier());
                    return Decision.success();
                })
                .batchTopic(GROUPED_BATCH_TOPIC, opts -> opts.pollInterval(Duration.ofMillis(30)), batch -> {
                    var out = new java.util.LinkedHashMap<Long, Decision>();
                    for (Task<String> t : batch) {
                        GROUPED_BATCH.add(t.payload());
                        out.put(t.id(), Decision.success());
                    }
                    return out;
                });
        }
    }

    @Service
    static class InvoiceService {
        private final Varde varde;

        InvoiceService(Varde varde) {
            this.varde = varde;
        }

        @Transactional
        public void submit(String customerId, int year) {
            varde.push(INVOICE_HANDLER_TOPIC, customerId, new Invoice(customerId, year));
        }

        @Transactional
        public void submitAndFail(String customerId, int year) {
            varde.push(INVOICE_HANDLER_TOPIC, customerId, new Invoice(customerId, year));
            throw new IllegalStateException("rollback!");
        }
    }
}
