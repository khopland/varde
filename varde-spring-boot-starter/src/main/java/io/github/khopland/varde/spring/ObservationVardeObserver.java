package io.github.khopland.varde.spring;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;
import io.micrometer.observation.transport.SenderContext;

/**
 * Micrometer Observation integration for Varde: propagates distributed tracing headers (W3C
 * {@code traceparent}/{@code tracestate}/{@code baggage}, B3, etc.) through {@code system_meta}
 * without touching user {@link Task#headers()}.
 */
public final class ObservationVardeObserver implements VardeObserver {

    public static final String PUSH_OBSERVATION = "varde.push";
    public static final String TASK_OBSERVATION = "varde.task";

    private final ObservationRegistry observations;

    public ObservationVardeObserver(ObservationRegistry observations) {
        this.observations = Objects.requireNonNull(observations, "observations");
    }

    @Override
    public Map<String, String> captureSystemMeta(String topic) {
        PushContext context = new PushContext(topic);
        Observation obs = Observation.createNotStarted(PUSH_OBSERVATION, () -> context, observations)
            .lowCardinalityKeyValue("topic", topic);
        obs.start();
        obs.stop();
        Map<String, String> carrier = context.getCarrier();
        return carrier == null || carrier.isEmpty() ? Map.of() : Collections.unmodifiableMap(carrier);
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        ReceiveContext context = new ReceiveContext(task.topic(), systemMeta);
        Observation obs = Observation.createNotStarted(TASK_OBSERVATION, () -> context, observations)
            .lowCardinalityKeyValue("topic", task.topic())
            .highCardinalityKeyValue("task.id", Long.toString(task.id()));
        obs.start();
        Observation.Scope scope = obs.openScope();
        return () -> {
            try {
                scope.close();
            } finally {
                obs.stop();
            }
        };
    }

    /** Producer context whose carrier becomes {@code task_body.system_meta}. */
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

    /** Consumer context reading propagated headers from {@code task_body.system_meta}. */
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
