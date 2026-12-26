package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeTask;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Metrics, traces and health checks. */
class ObservabilityTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideRuntimeConfigKey("quarkus.otel.sdk.disabled", "false")
        .overrideConfigKey("quarkus.otel.traces.exporter", "cdi")
        .overrideRuntimeConfigKey("quarkus.otel.bsp.schedule.delay", "50ms")
        .overrideRuntimeConfigKey("quarkus.varde.metrics.queue-refresh-interval", "100ms");

    static final List<SpanData> SPANS = new CopyOnWriteArrayList<>();
    static final List<String> TRACES = new CopyOnWriteArrayList<>();

    static class Jobs {
        @VardeTask(name = "job")
        void job(String payload) {
            TRACES.add(Span.current().getSpanContext().getTraceId());
        }

        @Produces
        @Singleton
        SpanExporter exporter() {
            return new SpanExporter() {
                @Override
                public CompletableResultCode export(Collection<SpanData> spans) {
                    SPANS.addAll(spans);
                    return CompletableResultCode.ofSuccess();
                }

                @Override
                public CompletableResultCode flush() {
                    return CompletableResultCode.ofSuccess();
                }

                @Override
                public CompletableResultCode shutdown() {
                    return CompletableResultCode.ofSuccess();
                }
            };
        }
    }

    @Inject
    Varde varde;
    @Inject
    Tracer tracer;

    @Test
    void aTaskIsTracedAndCounted() throws Exception {
        Span span = tracer.spanBuilder("caller").startSpan();
        try (var _ = span.makeCurrent()) {
            varde.push(TopicRef.of("job", String.class), "1", "x");
        } finally {
            span.end();
        }
        await(TRACES, () -> !TRACES.isEmpty());
        await(SPANS, () -> SPANS.stream().anyMatch(found -> found.getName().contains("job")));
        String metrics = get("/q/metrics").body();
        assertThat(metrics).contains("varde_task", "topic=\"job\"").contains("varde_queue");
        assertThat(SPANS).filteredOn(found -> found.getName().contains("job")).isNotEmpty();
    }

    @Test
    void theNodeIsReadyAndWell() throws Exception {
        assertThat(get("/q/health/ready").body()).contains("\"Varde\"", "\"UP\"").doesNotContain("Varde feeds");
        assertThat(get("/q/health/well").body()).contains("Varde feeds", "Varde workflows");
        assertThat(get("/q/health/live").body()).doesNotContain("Varde");
    }
}
