package io.github.khopland.varde.opentelemetry;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.junit.VardeExtension;

import io.opentelemetry.api.baggage.Baggage;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class OpenTelemetryVardeObserverTest {

    @VardeName("otel-orders")
    interface Orders extends TopicHandler<String> {}

    @VardeName("otel-invoices")
    interface Invoices extends PipelineHandler<String> {}

    @VardeName("otel-broken")
    interface Broken extends TopicHandler<String> {}

    private final InMemorySpanExporter spans = InMemorySpanExporter.create();
    private final OpenTelemetrySdk otel = OpenTelemetrySdk.builder()
        .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(spans)).build())
        .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
        .build();
    private final OpenTelemetryVardeObserver observer = OpenTelemetryVardeObserver.create(otel);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .observer(observer)
        .handler(new Orders() {
            @Override
            public Decision handle(Task<String> task) {
                // The handler runs in the task's span, so what it traces is part of the producer's trace
                Span.current().addEvent("handled " + task.payload());
                return Decision.success();
            }
        })
        .handler(Pipeline.forTopic(Invoices.class)
            .withEach("validate", (_, _) -> Decision.success())
            .build())
        .handler(new Broken() {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.retryPolicy(io.github.khopland.varde.RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) {
                throw new IllegalStateException("broken " + task.identifier());
            }
        }));

    @Test
    void aTaskContinuesTheTraceOfItsPush() {
        Tracer tracer = otel.getTracer("test");
        Span request = tracer.spanBuilder("POST /orders").startSpan();
        try (Scope _ = request.makeCurrent()) {
            ext.varde().push(Orders.class, "o-1", "book");
        } finally {
            request.end();
        }
        ext.tester().drain(Orders.class);

        SpanData push = span("push otel-orders");
        SpanData process = span("process otel-orders");
        assertThat(push.getKind()).isEqualTo(SpanKind.PRODUCER);
        assertThat(push.getParentSpanId()).isEqualTo(request.getSpanContext().getSpanId());
        assertThat(process.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(process.getTraceId()).isEqualTo(request.getSpanContext().getTraceId());
        assertThat(process.getParentSpanId()).isEqualTo(push.getSpanId());
        assertThat(process.getAttributes().get(OpenTelemetryVardeObserver.SYSTEM)).isEqualTo("varde");
        assertThat(process.getAttributes().get(OpenTelemetryVardeObserver.DESTINATION)).isEqualTo("otel-orders");
        assertThat(process.getAttributes().get(OpenTelemetryVardeObserver.OPERATION_TYPE)).isEqualTo("process");
        assertThat(process.getAttributes().get(OpenTelemetryVardeObserver.IDENTIFIER)).isEqualTo("o-1");
        assertThat(process.getAttributes().get(OpenTelemetryVardeObserver.MESSAGE_ID)).isNotBlank();
        assertThat(process.getEvents()).extracting(e -> e.getName()).containsExactly("handled book");
        assertThat(push.getAttributes().get(OpenTelemetryVardeObserver.OPERATION_TYPE)).isEqualTo("send");
    }

    @Test
    void aPipelineStepHasASpanInsideTheTasks() {
        ext.varde().push(Invoices.class, "i-1", "x");
        ext.tester().drain(Invoices.class);

        SpanData process = span("process otel-invoices");
        SpanData step = span("validate");
        assertThat(step.getKind()).isEqualTo(SpanKind.INTERNAL);
        assertThat(step.getParentSpanId()).isEqualTo(process.getSpanId());
        assertThat(step.getAttributes().get(OpenTelemetryVardeObserver.STEP)).isEqualTo("validate");
    }

    @Test
    void aFailedTaskMarksItsSpan() {
        ext.varde().push(Broken.class, "b-1", "x");
        ext.tester().drain(Broken.class);

        SpanData process = span("process otel-broken");
        assertThat(process.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(process.getEvents()).extracting(e -> e.getName()).contains("exception");
    }

    @Test
    void aTaskWithoutContextInSystemMetaContinuesATraceparentHeader() {
        String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        TestTask<String> task = TestTask.of("h-1", "x").withTopic("otel-orders").withHeaders(Map.of("traceparent", traceparent));

        try (VardeObserver.Scope _ = observer.openExecutionScope(task, Map.of())) {
            assertThat(Span.current().getSpanContext().getTraceId()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        }

        SpanData process = span("process otel-orders");
        assertThat(process.getParentSpanId()).isEqualTo("00f067aa0ba902b7");
    }

    @Test
    void aBatchOfTasksFromSeveralTracesLinksToEach() {
        TestTask<String> first = TestTask.of("a", "x").withHeaders(Map.of("traceparent",
            "00-11111111111111111111111111111111-1111111111111111-01"));
        TestTask<String> second = TestTask.of("b", "x").withHeaders(Map.of("traceparent",
            "00-22222222222222222222222222222222-2222222222222222-01"));

        observer.openBatchExecutionScope("otel-orders", List.of(first, second), List.of(Map.of(), Map.of())).close();

        SpanData batch = span("process otel-orders");
        assertThat(batch.getParentSpanContext().isValid()).isFalse();
        assertThat(batch.getLinks()).hasSize(2);
        assertThat(batch.getAttributes().get(OpenTelemetryVardeObserver.BATCH_COUNT)).isEqualTo(2L);
    }

    @Test
    void aThreadOfTheHandlerTracesInTheSpanOfTheTask() throws Exception {
        TestTask<String> task = TestTask.of("t-1", "x").withTopic("otel-orders");
        try (VardeObserver.Scope _ = observer.openExecutionScope(task, Map.of())) {
            VardeObserver.ContextSnapshot context = observer.captureContext();
            Thread thread = Thread.ofVirtual().start(() -> {
                try (VardeObserver.Scope _ = context.attach()) {
                    otel.getTracer("test").spanBuilder("call").startSpan().end();
                }
            });
            thread.join();
        }
        SpanData process = span("process otel-orders");
        assertThat(span("call").getParentSpanId()).isEqualTo(process.getSpanId());
    }

    @Test
    void onlyTheHeadersThatWereChosenAreInTheBaggage() {
        OpenTelemetryVardeObserver withBaggage = OpenTelemetryVardeObserver.create(otel, List.of(HeaderKey.TENANT_ID, HeaderKey.ACTOR_ID));
        TestTask<String> acme = TestTask.of("a", "x").withHeader(HeaderKey.TENANT_ID, "acme").withHeader(HeaderKey.ACTOR_ID, "kari")
            .withHeader("secret", "s");
        TestTask<String> globex = TestTask.of("b", "x").withHeader(HeaderKey.TENANT_ID, "globex").withHeader(HeaderKey.ACTOR_ID, "kari");

        try (VardeObserver.Scope _ = withBaggage.openExecutionScope(acme, Map.of())) {
            assertThat(baggage()).isEqualTo(Map.of("tenant-id", "acme", "actor-id", "kari"));
            try (VardeObserver.Scope _ = withBaggage.openHeaderScope(Map.of("tenant-id", "globex"))) {
                assertThat(baggage()).isEqualTo(Map.of("tenant-id", "globex"));
            }
            assertThat(baggage()).containsEntry("tenant-id", "acme");
        }
        try (VardeObserver.Scope _ = withBaggage.openBatchExecutionScope("t", List.of(acme, globex), List.of(Map.of(), Map.of()))) {
            assertThat(baggage()).isEqualTo(Map.of("actor-id", "kari"));
        }
        try (VardeObserver.Scope _ = observer.openExecutionScope(acme, Map.of())) {
            assertThat(baggage()).isEmpty();
        }
    }

    private static Map<String, String> baggage() {
        return Baggage.current().asMap().entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().getValue()));
    }

    private SpanData span(String name) {
        List<SpanData> found = spans.getFinishedSpanItems().stream().filter(s -> s.getName().equals(name)).toList();
        assertThat(found).as("spans named %s among %s", name, spans.getFinishedSpanItems()).hasSize(1);
        return found.getFirst();
    }
}
