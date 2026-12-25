package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;

/**
 * What time it is by the database's clock. This node's own clock may be wrong, or be set while the node runs, so it counts
 * only until the database has told the time. From then on the time passes by {@link System#nanoTime}.
 */
final class DatabaseClock {

    private record Reading(Instant time, long nanos) {
        Instant at(long nanoTime) {
            return time.plusNanos(nanoTime - nanos);
        }
    }

    private final NanoClock clock;
    private volatile Reading reading;

    DatabaseClock() {
        this(NanoClock.SYSTEM);
    }

    DatabaseClock(NanoClock clock) {
        this.clock = clock;
        this.reading = new Reading(clock.now(), clock.nanoTime());
    }

    Instant now() {
        return reading.at(clock.nanoTime());
    }

    /**
     * Takes in what the database said to a question sent at {@code askedNanos}. By now it is that time or up to a round trip
     * later, so the clock is only set if it is outside of that: an answer that was long on its way does not move it.
     */
    synchronized void told(Instant time, long askedNanos) {
        long nanos = clock.nanoTime();
        Instant now = reading.at(nanos);
        Instant latest = time.plus(Duration.ofNanos(nanos - askedNanos));
        if (now.isBefore(time)) {
            reading = new Reading(time, nanos);
        } else if (now.isAfter(latest)) {
            reading = new Reading(latest, nanos);
        }
    }
}
