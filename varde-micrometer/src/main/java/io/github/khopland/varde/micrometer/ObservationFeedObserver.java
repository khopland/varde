package io.github.khopland.varde.micrometer;

import java.util.Objects;

import io.github.khopland.varde.feed.FeedObserver;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

/**
 * Micrometer {@link Observation} integration for {@code varde-feed}: opens a {@value #POLL_OBSERVATION}
 * observation around each feed poll and replay step, attaching {@code feed} and {@code replay} as
 * low-cardinality key values and {@code partition} as a high-cardinality key value.
 */
public final class ObservationFeedObserver implements FeedObserver {

    public static final String POLL_OBSERVATION = "varde.feed.poll";

    private final ObservationRegistry observations;

    public ObservationFeedObserver(ObservationRegistry observations) {
        this.observations = Objects.requireNonNull(observations, "observations");
    }

    @Override
    public Scope openPollScope(String feed, String partition, boolean replay) {
        Observation obs = Observation.createNotStarted(POLL_OBSERVATION, observations)
            .contextualName("poll " + feed)
            .lowCardinalityKeyValue("feed", feed)
            .lowCardinalityKeyValue("replay", Boolean.toString(replay))
            .highCardinalityKeyValue("partition", partition);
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
