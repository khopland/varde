/**
 * Micrometer integration for Varde, usable without Spring: {@link io.github.khopland.varde.micrometer.MicrometerVardeObserver}
 * (task counters and timers), {@link io.github.khopland.varde.micrometer.ObservationVardeObserver} (Observation spans
 * continued across pushes) and {@link io.github.khopland.varde.micrometer.VardeQueueMetrics} (queue-depth gauges).
 * {@code varde-spring-boot-starter} registers all three when Micrometer is on the classpath.
 */
@NullMarked
package io.github.khopland.varde.micrometer;

import org.jspecify.annotations.NullMarked;
