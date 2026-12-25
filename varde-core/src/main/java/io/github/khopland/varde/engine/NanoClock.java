package io.github.khopland.varde.engine;

import java.time.Instant;

/** Monotonic and wall-clock source for engine coordination; injectable for deterministic simulation. */
interface NanoClock {

    NanoClock SYSTEM = new NanoClock() {
        @Override
        public long nanoTime() {
            return System.nanoTime();
        }

        @Override
        public Instant now() {
            return Instant.now();
        }
    };

    long nanoTime();

    Instant now();
}
