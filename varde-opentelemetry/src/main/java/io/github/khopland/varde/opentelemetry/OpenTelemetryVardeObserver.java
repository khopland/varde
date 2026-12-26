package io.github.khopland.varde.opentelemetry;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.baggage.Baggage;
import io.opentelemetry.api.baggage.BaggageBuilder;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Traces Varde with OpenTelemetry: a {@code push <topic>} span ({@link SpanKind#PRODUCER}) around each push, a
 * {@code process <topic>} span ({@link SpanKind#CONSUMER}) around each task or batch, and a span for each named
 * {@code Pipeline} step. Spans carry the {@code messaging.*} attributes of OpenTelemetry's conventions for messaging.
 *
 * <p>The push stores the trace's context, as W3C {@code traceparent}, {@code tracestate} and {@code baggage} or whatever
 * the propagators of {@code openTelemetry} write, in the task's {@code system_meta}, so the task continues the producer's
 * trace on whichever node runs it. A task whose {@code system_meta} has no context continues the one in its
 * {@linkplain Task#headers() headers}, such as a {@code traceparent} that a system outside Varde set.
 *
 * {@snippet :
 * Varde varde = Varde.builder(dataSource)
 *     .observer(OpenTelemetryVardeObserver.create(GlobalOpenTelemetry.get()))
 *     .build();
 * }
 */
@Experimental
public final class OpenTelemetryVardeObserver implements VardeObserver {

    /** The name of the {@link Tracer}. */
    public static final String INSTRUMENTATION_SCOPE = "io.github.khopland.varde";

    static final AttributeKey<String> SYSTEM = AttributeKey.stringKey("messaging.system");
    static final AttributeKey<String> DESTINATION = AttributeKey.stringKey("messaging.destination.name");
    static final AttributeKey<String> OPERATION_NAME = AttributeKey.stringKey("messaging.operation.name");
    static final AttributeKey<String> OPERATION_TYPE = AttributeKey.stringKey("messaging.operation.type");
    static final AttributeKey<String> MESSAGE_ID = AttributeKey.stringKey("messaging.message.id");
    static final AttributeKey<Long> BATCH_COUNT = AttributeKey.longKey("messaging.batch.message_count");
    static final AttributeKey<String> IDENTIFIER = AttributeKey.stringKey("varde.task.identifier");
    static final AttributeKey<Long> FAILURES = AttributeKey.longKey("varde.task.failures");
    static final AttributeKey<String> STEP = AttributeKey.stringKey("varde.step");

    private final Tracer tracer;
    private final TextMapPropagator propagator;

    /** The headers to have in the baggage. */
    private final Set<String> baggageHeaders;

    private OpenTelemetryVardeObserver(OpenTelemetry openTelemetry, Collection<? extends HeaderKey<?>> baggageHeaders) {
        Objects.requireNonNull(openTelemetry, "openTelemetry");
        this.tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE, version());
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
        this.baggageHeaders = baggageHeaders.stream().map(HeaderKey::name).collect(Collectors.toUnmodifiableSet());
    }

    /** An observer that traces with {@code openTelemetry}'s tracer and carries the context with its propagators. */
    public static OpenTelemetryVardeObserver create(OpenTelemetry openTelemetry) {
        return create(openTelemetry, List.of());
    }

    /**
     * Also has these headers of a task in the baggage while it runs, by their names. <b>Baggage leaves the application</b>: the
     * propagators send it along with calls to other services, so leave out what those must not see.
     */
    public static OpenTelemetryVardeObserver create(
        OpenTelemetry openTelemetry, Collection<? extends HeaderKey<?>> baggageHeaders
    ) {
        return new OpenTelemetryVardeObserver(openTelemetry, baggageHeaders);
    }

    @Override
    public PushScope openPushScope(String topic) {
        Span span = messaging(tracer.spanBuilder("push " + topic), topic, "push", "send")
            .setSpanKind(SpanKind.PRODUCER)
            .startSpan();
        Context context = Context.current().with(span);
        Map<String, String> carrier = new LinkedHashMap<>();
        propagator.inject(context, carrier, (map, key, value) -> {
            if (map != null) {
                map.put(key, value);
            }
        });
        return new SpanPushScope(span, context, Map.copyOf(carrier));
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        Context parent = withBaggage(extract(systemMeta, task.headers()), task.headers(), false);
        Span span = messaging(tracer.spanBuilder("process " + task.topic()), task.topic(), "process", "process")
            .setSpanKind(SpanKind.CONSUMER)
            .setParent(parent)
            .setAttribute(MESSAGE_ID, Long.toString(task.id()))
            .setAttribute(IDENTIFIER, task.identifier())
            .setAttribute(FAILURES, (long) task.failures())
            .startSpan();
        return new SpanScope(span, parent.with(span));
    }

    /**
     * Opens one {@code process} span for a batch. When every task carries the same context, as when one producer pushed
     * them all, the span continues that trace. Otherwise it starts a trace of its own, with a link to each task's.
     */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        SpanBuilder builder = messaging(tracer.spanBuilder("process " + topic), topic, "process", "process")
            .setSpanKind(SpanKind.CONSUMER)
            .setAttribute(BATCH_COUNT, (long) tasks.size());
        Set<SpanContext> producers = new LinkedHashSet<>();
        Context shared = null;
        for (int i = 0; i < tasks.size(); i++) {
            Context context = extract(i < systemMetas.size() ? systemMetas.get(i) : Map.of(), tasks.get(i).headers());
            SpanContext producer = Span.fromContext(context).getSpanContext();
            if (producer.isValid() && producers.add(producer)) {
                builder.addLink(producer);
                shared = context;
            }
        }
        Context parent = withBaggage(producers.size() == 1 && shared != null ? shared : Context.root(), sharedHeaders(tasks), false);
        Span span = builder.setParent(parent).startSpan();
        return new SpanScope(span, parent.with(span));
    }

    @Override
    public Scope openStepScope(String topic, String stepName) {
        Span span = tracer.spanBuilder(stepName)
            .setSpanKind(SpanKind.INTERNAL)
            .setAttribute(SYSTEM, "varde")
            .setAttribute(DESTINATION, topic)
            .setAttribute(STEP, stepName)
            .startSpan();
        return new SpanScope(span, Context.current().with(span));
    }

    @Override
    public Scope openHeaderScope(Map<String, String> headers) {
        return baggageHeaders.isEmpty() ? Scope.NOOP : attach(withBaggage(Context.current(), headers, true));
    }

    @Override
    public ContextSnapshot captureContext() {
        Context context = Context.current();
        return () -> attach(context);
    }

    @SuppressWarnings("MustBeClosedChecker") // whoever has the scope closes it
    private static Scope attach(Context context) {
        return context.makeCurrent()::close;
    }

    /** {@code context} with the baggage of {@code headers}. {@code clearOthers} takes out that of headers it does not have. */
    private Context withBaggage(Context context, Map<String, String> headers, boolean clearOthers) {
        if (baggageHeaders.isEmpty()) {
            return context;
        }
        BaggageBuilder baggage = Baggage.fromContext(context).toBuilder();
        for (String name : baggageHeaders) {
            String value = headers.get(name);
            if (value != null) {
                baggage.put(name, value);
            } else if (clearOthers) {
                baggage.remove(name);
            }
        }
        return context.with(baggage.build());
    }

    /** The headers that are the same for all tasks. */
    private Map<String, String> sharedHeaders(List<? extends Task<?>> tasks) {
        if (baggageHeaders.isEmpty()) {
            return Map.of();
        }
        Map<String, String> shared = new LinkedHashMap<>(tasks.getFirst().headers());
        tasks.forEach(task -> shared.entrySet().removeIf(e -> !e.getValue().equals(task.headers().get(e.getKey()))));
        return shared;
    }

    private static SpanBuilder messaging(SpanBuilder builder, String topic, String operation, String type) {
        return builder.setAttribute(SYSTEM, "varde")
            .setAttribute(DESTINATION, topic)
            .setAttribute(OPERATION_NAME, operation)
            .setAttribute(OPERATION_TYPE, type);
    }

    /** The context in {@code systemMeta}, or if it has none, in {@code headers}. */
    private Context extract(Map<String, String> systemMeta, Map<String, String> headers) {
        Context fromMeta = propagator.extract(Context.root(), systemMeta, MapGetter.INSTANCE);
        if (Span.fromContext(fromMeta).getSpanContext().isValid() || headers.isEmpty()) {
            return fromMeta;
        }
        return propagator.extract(Context.root(), headers, MapGetter.INSTANCE);
    }

    private static String version() {
        String version = OpenTelemetryVardeObserver.class.getPackage().getImplementationVersion();
        return version == null ? "unknown" : version;
    }

    private enum MapGetter implements TextMapGetter<Map<String, String>> {
        INSTANCE;

        @Override
        public @Nullable String get(@Nullable Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    }

    private static class SpanScope implements Scope {
        final Span span;
        private io.opentelemetry.context.@Nullable Scope current;

        /** Makes {@code context} current on this thread until {@link #close()}, which may be in another method. */
        @SuppressWarnings("MustBeClosedChecker")
        SpanScope(Span span, Context context) {
            this.span = span;
            this.current = context.makeCurrent();
        }

        /** Leaves the span's context on this thread, if it is still there. */
        final void leave() {
            io.opentelemetry.context.Scope open = current;
            if (open != null) {
                current = null;
                open.close();
            }
        }

        @Override
        public void onError(Throwable error) {
            span.recordException(error);
            span.setStatus(StatusCode.ERROR, error.getMessage() != null ? error.getMessage() : error.getClass().getName());
        }

        @Override
        public void close() {
            try {
                leave();
            } finally {
                span.end();
            }
        }
    }

    private static final class SpanPushScope extends SpanScope implements PushScope {
        private final Map<String, String> systemMeta;
        private boolean ended;

        SpanPushScope(Span span, Context context, Map<String, String> systemMeta) {
            super(span, context);
            this.systemMeta = systemMeta;
        }

        @Override
        public Map<String, String> systemMeta() {
            return systemMeta;
        }

        @Override
        public void detachScope() {
            leave();
        }

        @Override
        public void close() {
            if (!ended) {
                ended = true;
                super.close();
            }
        }
    }
}
