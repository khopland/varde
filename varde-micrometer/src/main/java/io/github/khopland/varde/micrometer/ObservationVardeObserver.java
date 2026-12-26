package io.github.khopland.varde.micrometer;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;
import io.micrometer.observation.transport.SenderContext;
import org.jspecify.annotations.Nullable;

/**
 * Micrometer Observation integration for Varde: propagates distributed tracing headers (W3C
 * {@code traceparent}/{@code tracestate}/{@code baggage}, B3, etc.) through {@code system_meta}
 * without touching user {@link Task#headers()}.
 *
 * <p>Spans are named as OpenTelemetry's conventions for messaging want it, such as {@code push orders} and
 * {@code process orders}, and carry the {@code messaging.*} attributes. Those are not tags of the meters that Micrometer
 * makes of observations, which have {@code topic}.
 */
public final class ObservationVardeObserver implements VardeObserver {

    public static final String PUSH_OBSERVATION = "varde.push";
    public static final String TASK_OBSERVATION = "varde.task";
    public static final String BATCH_OBSERVATION = "varde.batch";
    public static final String STEP_OBSERVATION = "varde.step";

    private final ObservationRegistry observations;

    public ObservationVardeObserver(ObservationRegistry observations) {
        this.observations = Objects.requireNonNull(observations, "observations");
    }

    @Override
    public PushScope openPushScope(String topic) {
        PushContext context = new PushContext(topic);
        Observation obs = messaging(Observation.createNotStarted(PUSH_OBSERVATION, () -> context, observations),
            topic, "push", "send");
        obs.start();
        Observation.Scope scope = obs.openScope();
        Map<String, String> carrier = context.getCarrier();
        Map<String, String> meta = carrier == null || carrier.isEmpty()
            ? Map.of()
            : Collections.unmodifiableMap(new LinkedHashMap<>(carrier));
        return new PushScope() {
            private boolean scopeClosed;
            private boolean stopped;

            @Override
            public Map<String, String> systemMeta() {
                return meta;
            }

            @Override
            public void detachScope() {
                if (!scopeClosed) {
                    scopeClosed = true;
                    scope.close();
                }
            }

            @Override
            public void onError(Throwable error) {
                obs.error(error);
            }

            @Override
            public void close() {
                try {
                    detachScope();
                } finally {
                    if (!stopped) {
                        stopped = true;
                        obs.stop();
                    }
                }
            }
        };
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        ReceiveContext context = new ReceiveContext(task.topic(), systemMeta);
        Observation obs = messaging(Observation.createNotStarted(TASK_OBSERVATION, () -> context, observations),
            task.topic(), "process", "process")
            .highCardinalityKeyValue("messaging.message.id", Long.toString(task.id()))
            .highCardinalityKeyValue("task.id", Long.toString(task.id()));
        obs.start();
        Observation.Scope scope = obs.openScope();
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                obs.error(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    obs.stop();
                }
            }
        };
    }

    /**
     * Opens one {@value #BATCH_OBSERVATION} observation around a batch handler call. When every task
     * carries the same propagated context (one producer pushed them all, for example with
     * {@code pushAll}), the batch continues that trace; otherwise it starts a new one, and each task's
     * own trace is continued by {@link Task#openScope()} (which {@code Pipeline} opens per task).
     */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        Map<String, String> shared = sharedMeta(systemMetas);
        Observation.Context context = shared != null ? new ReceiveContext(topic, shared) : new Observation.Context();
        Observation obs = messaging(Observation.createNotStarted(BATCH_OBSERVATION, () -> context, observations),
            topic, "process", "process")
            .highCardinalityKeyValue("messaging.batch.message_count", Integer.toString(tasks.size()))
            .highCardinalityKeyValue("batch.size", Integer.toString(tasks.size()));
        obs.start();
        Observation.Scope scope = obs.openScope();
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                obs.error(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    obs.stop();
                }
            }
        };
    }

    @Override
    public Scope openStepScope(String topic, String stepName) {
        Observation obs = Observation.createNotStarted(STEP_OBSERVATION, observations)
            .contextualName(stepName)
            .lowCardinalityKeyValue("topic", topic)
            .lowCardinalityKeyValue("step", stepName);
        obs.start();
        Observation.Scope scope = obs.openScope();
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                obs.error(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    obs.stop();
                }
            }
        };
    }

    /** The observation that is open on this thread, so that what other threads observe for the task belongs to it. */
    @Override
    public ContextSnapshot captureContext() {
        Observation current = observations.getCurrentObservation();
        return current == null ? ContextSnapshot.NOOP : () -> current.openScope()::close;
    }

    private static Observation messaging(Observation observation, String topic, String operation, String operationType) {
        return observation.contextualName(operation + " " + topic)
            .lowCardinalityKeyValue("topic", topic)
            .highCardinalityKeyValue("messaging.system", "varde")
            .highCardinalityKeyValue("messaging.destination.name", topic)
            .highCardinalityKeyValue("messaging.operation.name", operation)
            .highCardinalityKeyValue("messaging.operation.type", operationType);
    }

    private static @Nullable Map<String, String> sharedMeta(List<Map<String, String>> systemMetas) {
        if (systemMetas.isEmpty() || systemMetas.getFirst().isEmpty()) {
            return null;
        }
        Map<String, String> first = systemMetas.getFirst();
        for (int i = 1; i < systemMetas.size(); i++) {
            if (!first.equals(systemMetas.get(i))) {
                return null;
            }
        }
        return first;
    }

    /** Producer context whose carrier becomes {@code run_queue.system_meta}. */
    public static final class PushContext extends SenderContext<Map<String, String>> {
        private final String topic;

        PushContext(String topic) {
            super((carrier, key, value) -> {
                if (carrier != null) {
                    carrier.put(key, value);
                }
            }, Kind.PRODUCER);
            this.topic = topic;
            setCarrier(new LinkedHashMap<>());
            setRemoteServiceName("varde");
        }

        public String topic() {
            return topic;
        }
    }

    /** Consumer context reading propagated headers from {@code run_queue.system_meta}. */
    public static final class ReceiveContext extends ReceiverContext<Map<String, String>> {
        private final String topic;

        ReceiveContext(String topic, Map<String, String> systemMeta) {
            super((carrier, key) -> carrier != null ? carrier.get(key) : null, Kind.CONSUMER);
            this.topic = topic;
            setCarrier(systemMeta);
            setRemoteServiceName("varde");
        }

        public String topic() {
            return topic;
        }
    }
}
