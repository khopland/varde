package io.github.khopland.varde.micrometer;

import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.flow.FlowObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

/**
 * Micrometer {@link Observation} integration for {@code varde-flow}: opens a
 * {@value #ACTIVATION_OBSERVATION} observation around each workflow activation and a
 * {@value #STEP_OBSERVATION} observation around each live workflow step.
 */
public final class ObservationFlowObserver implements FlowObserver {

    public static final String ACTIVATION_OBSERVATION = "varde.flow.activation";
    public static final String STEP_OBSERVATION = "varde.flow.step";

    private final ObservationRegistry observations;

    public ObservationFlowObserver(ObservationRegistry observations) {
        this.observations = Objects.requireNonNull(observations, "observations");
    }

    @Override
    public Scope openActivationScope(String workflow, UUID runId, long activation) {
        Observation obs = Observation.createNotStarted(ACTIVATION_OBSERVATION, observations)
            .lowCardinalityKeyValue("workflow", workflow)
            .highCardinalityKeyValue("run.id", runId.toString())
            .highCardinalityKeyValue("activation", Long.toString(activation));
        return startScope(obs);
    }

    @Override
    public Scope openStepScope(String workflow, UUID runId, String stepName) {
        Observation obs = Observation.createNotStarted(STEP_OBSERVATION, observations)
            .lowCardinalityKeyValue("workflow", workflow)
            .lowCardinalityKeyValue("step", stepName)
            .highCardinalityKeyValue("run.id", runId.toString());
        return startScope(obs);
    }

    private static Scope startScope(Observation obs) {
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
}
